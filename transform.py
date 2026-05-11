"""
pipeline/transform.py
PySpark-based transformation layer.
Handles cleansing, type casting, business rule application, and staging table writes.
Large-scale distributed processing for high-volume enterprise datasets.
"""

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, DateType, StringType
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("KPIAnalyticsPipeline")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )


def cleanse_transactions(df: DataFrame) -> DataFrame:
    """
    Cleanse and standardize the raw transactions table.
    Removes duplicates, standardizes types, applies business rules,
    and flags anomalies for downstream review.
    """
    df = df.dropDuplicates(["transaction_id"])

    df = (
        df
        .withColumn("amount", F.col("amount").cast(DoubleType()))
        .withColumn("transaction_date", F.col("transaction_date").cast(DateType()))
        .withColumn("cost_center_id", F.upper(F.trim(F.col("cost_center_id"))))
        .withColumn("product_id", F.upper(F.trim(F.col("product_id"))))
    )

    # Null imputation strategy: flag rather than drop, preserving row count
    df = df.withColumn(
        "amount_flag",
        F.when(F.col("amount").isNull(), "MISSING_AMOUNT")
         .when(F.col("amount") < 0, "NEGATIVE_AMOUNT")
         .when(F.col("amount") > 1_000_000, "OUTLIER_HIGH")
         .otherwise("OK")
    )

    # Rolling 30-day z-score for anomaly detection per cost center
    window_30d = (
        Window.partitionBy("cost_center_id")
        .orderBy(F.col("transaction_date").cast("long"))
        .rangeBetween(-30 * 86400, 0)
    )
    df = (
        df
        .withColumn("rolling_mean", F.avg("amount").over(window_30d))
        .withColumn("rolling_std", F.stddev("amount").over(window_30d))
        .withColumn(
            "z_score",
            F.when(
                F.col("rolling_std") > 0,
                (F.col("amount") - F.col("rolling_mean")) / F.col("rolling_std")
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "is_anomaly",
            F.when(F.abs(F.col("z_score")) > 3.0, True).otherwise(False)
        )
    )

    anomaly_count = df.filter(F.col("is_anomaly")).count()
    logger.info("Anomaly detection complete: %d flagged transactions", anomaly_count)

    return df


def cleanse_supply_chain(df: DataFrame) -> DataFrame:
    """
    Cleanse supply chain event data.
    Standardizes delivery status categories and computes derived KPI columns.
    """
    df = df.dropDuplicates(["event_id"])

    status_map = {
        "on time": "ON_TIME",
        "on-time": "ON_TIME",
        "late": "LATE",
        "delayed": "LATE",
        "early": "EARLY",
        "cancelled": "CANCELLED",
    }
    mapping_expr = F.create_map(*[
        item for k, v in status_map.items() for item in [F.lit(k), F.lit(v)]
    ])

    df = (
        df
        .withColumn(
            "delivery_status_clean",
            F.coalesce(
                mapping_expr[F.lower(F.trim(F.col("delivery_status")))],
                F.lit("UNKNOWN")
            )
        )
        .withColumn(
            "is_on_time",
            F.when(F.col("delivery_status_clean") == "ON_TIME", True).otherwise(False)
        )
        .withColumn("lead_time_days", F.col("lead_time_days").cast(DoubleType()))
    )

    on_time_pct = df.filter(F.col("is_on_time")).count() / df.count()
    logger.info("Supply chain on-time delivery rate: %.2f%%", on_time_pct * 100)

    return df


def cleanse_operations(df: DataFrame) -> DataFrame:
    """Cleanse operational incident data. Computes resolution time and SLA compliance."""
    df = df.dropDuplicates(["incident_id"])

    df = (
        df
        .withColumn("opened_at", F.to_timestamp("opened_at"))
        .withColumn("resolved_at", F.to_timestamp("resolved_at"))
        .withColumn(
            "resolution_hours",
            (F.unix_timestamp("resolved_at") - F.unix_timestamp("opened_at")) / 3600.0
        )
        .withColumn(
            "sla_met",
            F.when(
                F.col("priority") == "P1", F.col("resolution_hours") <= 4
            ).when(
                F.col("priority") == "P2", F.col("resolution_hours") <= 24
            ).otherwise(
                F.col("resolution_hours") <= 72
            )
        )
    )
    return df


def run_transformation(source_schema: str, target_schema: str, **kwargs) -> dict:
    """
    Airflow-callable entry point.
    Reads from Snowflake raw schema via Spark JDBC, applies domain transforms,
    and writes cleansed data to the staging schema.
    """
    spark = get_spark()

    jdbc_url = "jdbc:snowflake://<account>.snowflakecomputing.com"
    jdbc_opts = {
        "sfDatabase": "ANALYTICS_DB",
        "sfWarehouse": "TRANSFORM_WH",
        "sfRole": "DATA_PIPELINE",
    }

    results = {}

    transforms = [
        ("raw_transactions", "stg_transactions", cleanse_transactions),
        ("raw_supply_chain_events", "stg_supply_chain_events", cleanse_supply_chain),
        ("raw_incidents", "stg_incidents", cleanse_operations),
    ]

    for source_table, target_table, transform_fn in transforms:
        logger.info("Transforming %s.%s", source_schema, source_table)
        df = (
            spark.read.format("net.snowflake.spark.snowflake")
            .options(**jdbc_opts)
            .option("dbtable", f"{source_schema}.{source_table}")
            .load()
        )

        row_count_before = df.count()
        df_clean = transform_fn(df)
        row_count_after = df_clean.count()

        (
            df_clean.write.format("net.snowflake.spark.snowflake")
            .options(**jdbc_opts)
            .option("dbtable", f"{target_schema}.{target_table}")
            .mode("overwrite")
            .save()
        )

        logger.info(
            "%s: %d → %d rows (%.1f%% retention)",
            source_table, row_count_before, row_count_after,
            100 * row_count_after / max(row_count_before, 1)
        )
        results[source_table] = {
            "rows_in": row_count_before,
            "rows_out": row_count_after,
        }

    spark.stop()
    return results
