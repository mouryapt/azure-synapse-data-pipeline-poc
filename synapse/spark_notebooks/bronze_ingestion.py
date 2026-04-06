"""
Synapse Spark Notebook: Bronze Layer Ingestion
==============================================
Validates and writes raw Parquet data from ADLS Gen2 Bronze zone into
Bronze Delta tables with schema enforcement and ingestion metadata.

Designed to run on Azure Synapse Analytics Spark Pool.
Triggered by ADF pipeline PL_Silver_Synapse_Transform.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType, DateType, LongType
)
from delta.tables import DeltaTable
import logging

# ---------------------------------------------------------------------------
# Parameters (injected by ADF / Synapse notebook parameters cell)
# ---------------------------------------------------------------------------
# In Synapse, these are set via notebook parameters. For local testing,
# use default values below.
try:
    dbutils  # type: ignore  # noqa: F821 — Synapse runtime provides this
    bronze_source_path = dbutils.widgets.get("bronze_source_path")  # type: ignore
    bronze_delta_path = dbutils.widgets.get("bronze_delta_path")  # type: ignore
    table_name = dbutils.widgets.get("table_name")
    ingestion_date = dbutils.widgets.get("ingestion_date")
except Exception:
    # Fallback for local pytest execution
    bronze_source_path = "abfss://bronze@<storage>.dfs.core.windows.net/dbo.orders/year=2026/month=04/day=06/"
    bronze_delta_path = "abfss://bronze@<storage>.dfs.core.windows.net/delta/orders/"
    table_name = "orders"
    ingestion_date = "2026-04-06"

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Spark Session (Synapse runtime provides this; local testing creates one)
# ---------------------------------------------------------------------------
try:
    spark  # type: ignore  # noqa: F821 — Synapse provides spark session
except NameError:
    spark = (
        SparkSession.builder
        .appName(f"bronze_ingestion_{table_name}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

# ---------------------------------------------------------------------------
# Schema Registry — explicit schemas per source table
# ---------------------------------------------------------------------------
SCHEMA_REGISTRY = {
    "orders": StructType([
        StructField("order_id", LongType(), False),
        StructField("customer_id", LongType(), True),
        StructField("order_date", DateType(), True),
        StructField("product_code", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("region_code", StringType(), True),
        StructField("status", StringType(), True),
        StructField("_ingested_at", TimestampType(), True),
    ]),
    "customers": StructType([
        StructField("customer_id", LongType(), False),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("region_code", StringType(), True),
        StructField("created_date", DateType(), True),
        StructField("_ingested_at", TimestampType(), True),
    ]),
}


def validate_schema(df, expected_schema: StructType, table: str) -> bool:
    """Validate that the ingested dataframe matches the expected schema."""
    actual_fields = {f.name: f.dataType for f in df.schema.fields}
    expected_fields = {f.name: f.dataType for f in expected_schema.fields}

    missing_cols = set(expected_fields.keys()) - set(actual_fields.keys())
    if missing_cols:
        logger.error(f"[{table}] Schema validation FAILED — missing columns: {missing_cols}")
        return False

    logger.info(f"[{table}] Schema validation PASSED — {len(actual_fields)} columns present")
    return True


def data_quality_checks(df, table: str) -> dict:
    """Run row-level data quality checks. Returns a dict of metrics."""
    row_count = df.count()
    null_counts = {}

    # Check nulls on non-nullable columns
    key_col = "order_id" if table == "orders" else "customer_id"
    null_key = df.filter(F.col(key_col).isNull()).count()
    null_counts[key_col] = null_key

    # Duplicate check on primary key
    duplicate_count = row_count - df.dropDuplicates([key_col]).count()

    metrics = {
        "row_count": row_count,
        "null_primary_key": null_key,
        "duplicate_rows": duplicate_count,
        "dq_passed": (null_key == 0) and (duplicate_count == 0),
    }

    logger.info(f"[{table}] DQ Metrics: {metrics}")
    return metrics


def write_bronze_delta(df, delta_path: str, table: str, partition_col: str = "ingestion_date"):
    """Write or merge DataFrame into Bronze Delta table."""
    # Add pipeline metadata columns
    df_with_meta = (
        df
        .withColumn("_bronze_loaded_at", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(ingestion_date))
        .withColumn("ingestion_date", F.lit(ingestion_date).cast(DateType()))
    )

    if DeltaTable.isDeltaTable(spark, delta_path):
        logger.info(f"[{table}] Delta table exists — performing MERGE (upsert)")
        key_col = "order_id" if table == "orders" else "customer_id"
        delta_tbl = DeltaTable.forPath(spark, delta_path)
        (
            delta_tbl.alias("existing")
            .merge(
                df_with_meta.alias("incoming"),
                f"existing.{key_col} = incoming.{key_col}"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        logger.info(f"[{table}] Delta table does not exist — creating with initial write")
        (
            df_with_meta
            .write
            .format("delta")
            .mode("overwrite")
            .partitionBy(partition_col)
            .option("overwriteSchema", "true")
            .save(delta_path)
        )
    logger.info(f"[{table}] Bronze Delta write complete at: {delta_path}")


def run_bronze_ingestion():
    """Main entry point for Bronze layer ingestion."""
    logger.info(f"Starting Bronze ingestion for table: {table_name}, date: {ingestion_date}")

    # 1. Read raw Parquet from ADLS Gen2 Bronze zone
    expected_schema = SCHEMA_REGISTRY.get(table_name)
    if expected_schema:
        raw_df = spark.read.schema(expected_schema).parquet(bronze_source_path)
    else:
        logger.warning(f"No schema registered for {table_name} — inferring schema")
        raw_df = spark.read.parquet(bronze_source_path)

    logger.info(f"[{table_name}] Read {raw_df.count()} rows from: {bronze_source_path}")

    # 2. Schema validation
    if expected_schema and not validate_schema(raw_df, expected_schema, table_name):
        raise ValueError(f"Schema validation failed for {table_name} — aborting Bronze ingestion")

    # 3. Data quality checks
    dq_metrics = data_quality_checks(raw_df, table_name)
    if not dq_metrics["dq_passed"]:
        logger.error(f"[{table_name}] DQ checks FAILED: {dq_metrics}")
        raise ValueError(f"Data quality gates failed for {table_name}")

    # 4. Write to Bronze Delta
    write_bronze_delta(raw_df, bronze_delta_path, table_name)

    logger.info(f"[{table_name}] Bronze ingestion complete. Rows processed: {dq_metrics['row_count']}")
    return dq_metrics


if __name__ == "__main__":
    metrics = run_bronze_ingestion()
    print(f"Bronze ingestion complete: {metrics}")
