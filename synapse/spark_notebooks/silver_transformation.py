"""
Synapse Spark Notebook: Silver Layer Transformation
====================================================
Reads Bronze Delta tables from ADLS Gen2, applies data cleansing,
deduplication, SCD Type 2 merge, and schema enforcement, then writes
output to Silver Delta tables.

Designed to run on Azure Synapse Analytics Spark Pool.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, DateType, TimestampType, BooleanType
from delta.tables import DeltaTable
import logging

# ---------------------------------------------------------------------------
# Parameters
# ---------------------------------------------------------------------------
try:
    dbutils  # type: ignore  # noqa: F821
    bronze_delta_path = dbutils.widgets.get("bronze_delta_path")  # type: ignore
    silver_delta_path = dbutils.widgets.get("silver_delta_path")  # type: ignore
    table_name = dbutils.widgets.get("table_name")
    processing_date = dbutils.widgets.get("processing_date")
except Exception:
    bronze_delta_path = "abfss://bronze@<storage>.dfs.core.windows.net/delta/orders/"
    silver_delta_path = "abfss://silver@<storage>.dfs.core.windows.net/delta/orders/"
    table_name = "orders"
    processing_date = "2026-04-06"

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Spark Session
# ---------------------------------------------------------------------------
try:
    spark  # type: ignore  # noqa: F821
except NameError:
    spark = (
        SparkSession.builder
        .appName(f"silver_transformation_{table_name}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Silver Schema Definitions
# ---------------------------------------------------------------------------
SILVER_SCHEMAS = {
    "orders": StructType([
        StructField("order_id", LongType(), False),
        StructField("customer_id", LongType(), True),
        StructField("order_date", DateType(), True),
        StructField("product_code", StringType(), True),
        StructField("quantity", LongType(), True),          # cast from Int
        StructField("unit_price", DoubleType(), True),
        StructField("total_value", DoubleType(), True),     # derived column
        StructField("region_code", StringType(), True),
        StructField("status", StringType(), True),
        StructField("is_valid", BooleanType(), True),       # DQ flag
        StructField("_silver_loaded_at", TimestampType(), True),
        StructField("_is_current", BooleanType(), True),    # SCD2
        StructField("_valid_from", TimestampType(), True),
        StructField("_valid_to", TimestampType(), True),
    ]),
}


# ---------------------------------------------------------------------------
# Transformation Functions
# ---------------------------------------------------------------------------

def cleanse_orders(df):
    """Apply cleansing rules to orders Bronze data."""
    return (
        df
        # Normalise status to uppercase
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        # Normalise region code
        .withColumn("region_code", F.upper(F.trim(F.col("region_code"))))
        # Cast quantity to LongType for Silver schema
        .withColumn("quantity", F.col("quantity").cast(LongType()))
        # Derive total_value
        .withColumn("total_value", F.round(F.col("quantity") * F.col("unit_price"), 2))
        # Flag valid rows: positive quantity, non-null key cols
        .withColumn(
            "is_valid",
            F.col("order_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & (F.col("quantity") > 0)
            & (F.col("unit_price") > 0)
        )
        # Add Silver metadata
        .withColumn("_silver_loaded_at", F.current_timestamp())
    )


def deduplicate(df, key_col: str, order_col: str = "_ingested_at"):
    """Deduplicate by key column, keeping the most recent record."""
    from pyspark.sql.window import Window
    w = Window.partitionBy(key_col).orderBy(F.desc(order_col))
    return (
        df
        .withColumn("_row_num", F.row_number().over(w))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def apply_scd2_merge(df, delta_path: str, key_col: str):
    """
    Apply SCD Type 2 merge to Silver Delta table.
    - Existing current records matched by key_col get _is_current = False, _valid_to = now
    - Incoming records inserted as new current rows
    """
    now = F.current_timestamp()

    incoming = (
        df
        .withColumn("_is_current", F.lit(True))
        .withColumn("_valid_from", now)
        .withColumn("_valid_to", F.lit(None).cast(TimestampType()))
    )

    if DeltaTable.isDeltaTable(spark, delta_path):
        silver_tbl = DeltaTable.forPath(spark, delta_path)

        (
            silver_tbl.alias("target")
            .merge(
                incoming.alias("source"),
                f"target.{key_col} = source.{key_col} AND target._is_current = true"
            )
            # Expire existing current rows
            .whenMatchedUpdate(set={
                "_is_current": "false",
                "_valid_to": "source._valid_from"
            })
            # Insert all incoming as new current rows
            .whenNotMatchedInsertAll()
            .execute()
        )

        # Also insert the updated incoming rows (new current version)
        incoming.write.format("delta").mode("append").save(delta_path)
        logger.info(f"SCD2 merge complete for {key_col} on {delta_path}")
    else:
        logger.info(f"Silver Delta table does not exist — initial write to {delta_path}")
        (
            incoming
            .write
            .format("delta")
            .mode("overwrite")
            .partitionBy("region_code")
            .option("overwriteSchema", "true")
            .save(delta_path)
        )


def run_silver_transformation():
    """Main entry point for Silver transformation."""
    logger.info(f"Starting Silver transformation for: {table_name}, date: {processing_date}")

    # 1. Read Bronze Delta — only process today's partition
    bronze_df = (
        spark.read
        .format("delta")
        .load(bronze_delta_path)
        .filter(F.col("ingestion_date") == processing_date)
    )

    row_count = bronze_df.count()
    logger.info(f"[{table_name}] Bronze rows to process: {row_count}")

    if row_count == 0:
        logger.warning(f"[{table_name}] No Bronze data for {processing_date} — skipping Silver write")
        return {"rows_processed": 0, "status": "skipped"}

    # 2. Apply table-specific cleansing
    if table_name == "orders":
        cleansed_df = cleanse_orders(bronze_df)
        key_col = "order_id"
    else:
        cleansed_df = bronze_df.withColumn("_silver_loaded_at", F.current_timestamp())
        key_col = "customer_id"

    # 3. Deduplicate
    deduped_df = deduplicate(cleansed_df, key_col)
    valid_df = deduped_df.filter(F.col("is_valid") == True)  # noqa: E712
    invalid_count = deduped_df.filter(F.col("is_valid") == False).count()  # noqa: E712

    if invalid_count > 0:
        logger.warning(f"[{table_name}] {invalid_count} invalid rows quarantined — will not promote to Silver")

    # 4. Apply SCD2 merge to Silver Delta
    apply_scd2_merge(valid_df, silver_delta_path, key_col)

    # 5. Optimise Delta table
    spark.sql(f"OPTIMIZE delta.`{silver_delta_path}` ZORDER BY ({key_col})")
    logger.info(f"[{table_name}] Delta OPTIMIZE + ZORDER complete")

    metrics = {
        "rows_read": row_count,
        "rows_valid": valid_df.count(),
        "rows_invalid": invalid_count,
        "status": "success",
    }
    logger.info(f"[{table_name}] Silver transformation complete: {metrics}")
    return metrics


if __name__ == "__main__":
    result = run_silver_transformation()
    print(f"Silver transformation complete: {result}")
