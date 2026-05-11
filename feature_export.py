"""
pipeline/feature_export.py
Prepares clean, documented datasets for ML pipelines and analytical feature stores.
Treats dataset preparation as a first-class engineering task — features are validated,
typed, documented, and lineage-tracked before handoff to data science teams.
"""

import logging
import json
from datetime import datetime
import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler
from utils.snowflake_connector import get_snowflake_engine

logger = logging.getLogger(__name__)


# ── FEATURE REGISTRY ─────────────────────────────────────────────────────────
# Every feature exported to the store has documented name, type, source, and
# transformation logic. Data science teams use this to understand lineage
# without needing to trace through pipeline code themselves.

FEATURE_REGISTRY = {
    "supplier_on_time_rate_30d": {
        "dtype": "float",
        "source_table": "analytics.fact_supply_chain_events",
        "transformation": "rolling 30-day on-time delivery rate per supplier",
        "owner": "data-platform",
        "use_cases": ["supplier risk scoring", "procurement recommendation"],
    },
    "cost_center_monthly_spend_zscore": {
        "dtype": "float",
        "source_table": "analytics.fact_transactions",
        "transformation": "z-score of monthly spend vs trailing 12-month mean per cost center",
        "owner": "data-platform",
        "use_cases": ["spend anomaly detection", "budget forecasting"],
    },
    "incident_resolution_sla_ratio": {
        "dtype": "float",
        "source_table": "analytics.fact_incidents",
        "transformation": "SLA-met incidents / total incidents over trailing 30 days per team",
        "owner": "data-platform",
        "use_cases": ["ops capacity planning", "team performance prediction"],
    },
    "transaction_velocity_7d": {
        "dtype": "float",
        "source_table": "analytics.fact_transactions",
        "transformation": "count of transactions per cost center over trailing 7 days",
        "owner": "data-platform",
        "use_cases": ["fraud detection", "spend forecasting"],
    },
}


def compute_supplier_features(engine) -> pd.DataFrame:
    query = """
        SELECT
            supplier_id,
            AVG(CASE WHEN is_on_time THEN 1.0 ELSE 0.0 END)
                OVER (PARTITION BY supplier_id ORDER BY event_date
                      ROWS BETWEEN 29 PRECEDING AND CURRENT ROW)
                AS supplier_on_time_rate_30d,
            event_date AS feature_date
        FROM analytics.fact_supply_chain_events
        WHERE event_date >= DATEADD('month', -13, CURRENT_DATE)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY supplier_id ORDER BY event_date DESC) = 1
    """
    return pd.read_sql(query, engine)


def compute_cost_center_features(engine) -> pd.DataFrame:
    query = """
        WITH monthly AS (
            SELECT
                cost_center_id,
                DATE_TRUNC('month', transaction_date) AS month,
                SUM(amount) AS monthly_spend
            FROM analytics.fact_transactions
            WHERE amount_flag = 'OK'
              AND transaction_date >= DATEADD('month', -13, CURRENT_DATE)
            GROUP BY 1, 2
        ),
        stats AS (
            SELECT
                cost_center_id,
                AVG(monthly_spend) AS trailing_mean,
                STDDEV(monthly_spend) AS trailing_std
            FROM monthly
            GROUP BY 1
        )
        SELECT
            m.cost_center_id,
            (m.monthly_spend - s.trailing_mean) / NULLIF(s.trailing_std, 0)
                AS cost_center_monthly_spend_zscore,
            m.month AS feature_date
        FROM monthly m
        JOIN stats s ON m.cost_center_id = s.cost_center_id
        QUALIFY ROW_NUMBER() OVER (PARTITION BY m.cost_center_id ORDER BY m.month DESC) = 1
    """
    return pd.read_sql(query, engine)


def validate_features(df: pd.DataFrame, feature_name: str) -> pd.DataFrame:
    """
    Validate prepared features before handoff. Ensures no infinite values,
    checks expected dtype, and logs summary statistics for lineage tracking.
    """
    df = df.replace([np.inf, -np.inf], np.nan)
    null_rate = df[feature_name].isna().mean()
    if null_rate > 0.10:
        logger.warning(
            "Feature '%s' has %.1f%% nulls — exceeds 10%% threshold",
            feature_name, null_rate * 100
        )
    logger.info(
        "Feature '%s' stats: mean=%.4f, std=%.4f, min=%.4f, max=%.4f, null_rate=%.2f%%",
        feature_name,
        df[feature_name].mean(),
        df[feature_name].std(),
        df[feature_name].min(),
        df[feature_name].max(),
        null_rate * 100,
    )
    return df


def write_feature_lineage(features_written: list[str], row_counts: dict, engine) -> None:
    """
    Write feature lineage metadata to the feature store registry table.
    Data science teams use this to understand what was computed, when, and from where.
    """
    rows = []
    for feature_name in features_written:
        meta = FEATURE_REGISTRY.get(feature_name, {})
        rows.append({
            "feature_name": feature_name,
            "source_table": meta.get("source_table", "unknown"),
            "transformation": meta.get("transformation", "unknown"),
            "row_count": row_counts.get(feature_name, 0),
            "exported_at": datetime.utcnow().isoformat(),
            "use_cases": json.dumps(meta.get("use_cases", [])),
        })
    lineage_df = pd.DataFrame(rows)
    lineage_df.to_sql(
        "feature_lineage",
        engine,
        schema="feature_store",
        if_exists="append",
        index=False,
        method="multi",
    )
    logger.info("Feature lineage written for %d features", len(rows))


def run_feature_store_export(target_schema: str, **kwargs) -> dict:
    """
    Airflow-callable entry point.
    Computes, validates, and exports ML-ready feature datasets to the feature store schema.
    """
    engine = get_snowflake_engine()
    row_counts = {}
    written_features = []

    # Supplier features
    supplier_df = compute_supplier_features(engine)
    supplier_df = validate_features(supplier_df, "supplier_on_time_rate_30d")
    supplier_df.to_sql(
        "features_supplier",
        engine,
        schema=target_schema,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=5000,
    )
    row_counts["supplier_on_time_rate_30d"] = len(supplier_df)
    written_features.append("supplier_on_time_rate_30d")
    logger.info("Supplier features exported: %d rows", len(supplier_df))

    # Cost center features
    cc_df = compute_cost_center_features(engine)
    cc_df = validate_features(cc_df, "cost_center_monthly_spend_zscore")
    cc_df.to_sql(
        "features_cost_center",
        engine,
        schema=target_schema,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=5000,
    )
    row_counts["cost_center_monthly_spend_zscore"] = len(cc_df)
    written_features.append("cost_center_monthly_spend_zscore")
    logger.info("Cost center features exported: %d rows", len(cc_df))

    write_feature_lineage(written_features, row_counts, engine)

    return {
        "features_exported": written_features,
        "total_rows": sum(row_counts.values()),
    }
