"""
pipeline/kpi_aggregation.py
Develops and maintains KPI frameworks across finance, supply chain, and operations domains.
Ensures data definitions are consistent across systems and documents them clearly.
All KPI definitions are centralized here — single source of truth.
"""

import logging
from dataclasses import dataclass
from typing import Optional
import pandas as pd
from utils.snowflake_connector import get_snowflake_engine

logger = logging.getLogger(__name__)

# ── KPI DEFINITIONS ─────────────────────────────────────────────────────────
# Centralized definition registry. Any definition change here propagates
# to all downstream dashboards, reports, and ML features automatically.

KPI_DEFINITIONS = {
    "finance": {
        "revenue_vs_budget_variance": {
            "description": "Difference between actual revenue and budgeted revenue, as a percentage.",
            "formula": "(actual_revenue - budget_revenue) / budget_revenue * 100",
            "grain": "cost_center × fiscal_month",
            "owner": "Finance team",
        },
        "cost_per_transaction": {
            "description": "Total operating cost divided by transaction count in the period.",
            "formula": "total_opex / transaction_count",
            "grain": "cost_center × fiscal_month",
            "owner": "Finance team",
        },
    },
    "supply_chain": {
        "on_time_delivery_rate": {
            "description": "Percentage of supplier deliveries that arrived on or before committed date.",
            "formula": "on_time_deliveries / total_deliveries * 100",
            "grain": "supplier × month",
            "owner": "Supply chain team",
        },
        "inventory_turns": {
            "description": "Cost of goods sold divided by average inventory value in the period.",
            "formula": "cogs / avg_inventory_value",
            "grain": "product_category × quarter",
            "owner": "Supply chain team",
        },
    },
    "operations": {
        "sla_compliance_rate": {
            "description": "Percentage of incidents resolved within the SLA time window for their priority tier.",
            "formula": "sla_met_incidents / total_incidents * 100",
            "grain": "team × week",
            "owner": "Operations team",
        },
        "mean_time_to_resolve": {
            "description": "Average hours from incident open to resolved, grouped by priority.",
            "formula": "avg(resolved_at - opened_at) in hours",
            "grain": "priority × week",
            "owner": "Operations team",
        },
    },
}


@dataclass
class KPIResult:
    domain: str
    kpi_name: str
    period: str
    value: float
    unit: str
    grain: str


def compute_finance_kpis(engine) -> list[KPIResult]:
    query = """
        WITH actuals AS (
            SELECT
                cost_center_id,
                DATE_TRUNC('month', transaction_date)  AS fiscal_month,
                SUM(amount)                            AS actual_revenue,
                COUNT(*)                               AS transaction_count
            FROM analytics.fact_transactions
            WHERE amount_flag = 'OK'
              AND transaction_date >= DATEADD('month', -12, CURRENT_DATE)
            GROUP BY 1, 2
        ),
        budget AS (
            SELECT cost_center_id, fiscal_month, budget_amount
            FROM analytics.dim_budget
        )
        SELECT
            a.cost_center_id,
            a.fiscal_month,
            a.actual_revenue,
            b.budget_amount,
            (a.actual_revenue - b.budget_amount) / NULLIF(b.budget_amount, 0) * 100
                AS revenue_vs_budget_variance_pct,
            a.transaction_count
        FROM actuals a
        LEFT JOIN budget b
            ON a.cost_center_id = b.cost_center_id
           AND a.fiscal_month    = b.fiscal_month
        ORDER BY a.fiscal_month
    """
    df = pd.read_sql(query, engine)
    results = []
    for _, row in df.iterrows():
        results.append(KPIResult(
            domain="finance",
            kpi_name="revenue_vs_budget_variance",
            period=str(row["fiscal_month"])[:7],
            value=round(float(row["revenue_vs_budget_variance_pct"] or 0), 2),
            unit="%",
            grain=f"{row['cost_center_id']} × {str(row['fiscal_month'])[:7]}",
        ))
    logger.info("Finance KPIs computed: %d rows", len(results))
    return results


def compute_supply_chain_kpis(engine) -> list[KPIResult]:
    query = """
        SELECT
            DATE_TRUNC('month', event_date)            AS period_month,
            supplier_id,
            COUNT(*)                                   AS total_deliveries,
            SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) AS on_time_deliveries,
            SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0) * 100            AS on_time_delivery_rate
        FROM analytics.fact_supply_chain_events
        WHERE event_date >= DATEADD('month', -12, CURRENT_DATE)
        GROUP BY 1, 2
        ORDER BY 1
    """
    df = pd.read_sql(query, engine)
    results = []
    for _, row in df.iterrows():
        results.append(KPIResult(
            domain="supply_chain",
            kpi_name="on_time_delivery_rate",
            period=str(row["period_month"])[:7],
            value=round(float(row["on_time_delivery_rate"] or 0), 2),
            unit="%",
            grain=f"{row['supplier_id']} × {str(row['period_month'])[:7]}",
        ))
    logger.info("Supply chain KPIs computed: %d rows", len(results))
    return results


def compute_operations_kpis(engine) -> list[KPIResult]:
    query = """
        SELECT
            DATE_TRUNC('week', opened_at)              AS period_week,
            priority,
            COUNT(*)                                   AS total_incidents,
            SUM(CASE WHEN sla_met THEN 1 ELSE 0 END)  AS sla_met_count,
            SUM(CASE WHEN sla_met THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0) * 100            AS sla_compliance_rate,
            AVG(resolution_hours)                      AS mean_time_to_resolve_hours
        FROM analytics.fact_incidents
        WHERE opened_at >= DATEADD('month', -12, CURRENT_DATE)
        GROUP BY 1, 2
        ORDER BY 1
    """
    df = pd.read_sql(query, engine)
    results = []
    for _, row in df.iterrows():
        results.append(KPIResult(
            domain="operations",
            kpi_name="sla_compliance_rate",
            period=str(row["period_week"])[:10],
            value=round(float(row["sla_compliance_rate"] or 0), 2),
            unit="%",
            grain=f"P{row['priority']} × {str(row['period_week'])[:10]}",
        ))
    logger.info("Operations KPIs computed: %d rows", len(results))
    return results


def persist_kpis(results: list[KPIResult], engine) -> None:
    rows = [
        {
            "domain": r.domain,
            "kpi_name": r.kpi_name,
            "period": r.period,
            "value": r.value,
            "unit": r.unit,
            "grain": r.grain,
        }
        for r in results
    ]
    df = pd.DataFrame(rows)
    df.to_sql(
        "kpi_results",
        engine,
        schema="analytics",
        if_exists="append",
        index=False,
        method="multi",
    )
    logger.info("Persisted %d KPI rows to analytics.kpi_results", len(rows))


def run_kpi_aggregation(domains: list[str], **kwargs) -> dict:
    """Airflow-callable entry point. Computes and persists KPIs for the specified domains."""
    engine = get_snowflake_engine()
    all_results = []

    domain_fn_map = {
        "finance": compute_finance_kpis,
        "supply_chain": compute_supply_chain_kpis,
        "operations": compute_operations_kpis,
    }

    for domain in domains:
        if domain not in domain_fn_map:
            logger.warning("Unknown domain: %s — skipping", domain)
            continue
        results = domain_fn_map[domain](engine)
        all_results.extend(results)

    persist_kpis(all_results, engine)
    return {"total_kpi_rows": len(all_results), "domains": domains}
