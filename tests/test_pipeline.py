"""
Unit Tests — Azure Synapse Data Pipeline POC
=============================================
Tests for Silver transformation logic, Bronze ingestion schema validation,
ADLS Gen2 connector utilities, and data quality checks.

Run with: pytest tests/ -v --cov=synapse --cov=pipelines
"""

import pytest
from datetime import date, datetime
from unittest.mock import MagicMock, patch, call
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType,
    DateType, TimestampType, BooleanType, IntegerType
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    """Create a SparkSession for testing."""
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("test_pipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


@pytest.fixture
def sample_orders_df(spark):
    """Return a sample orders DataFrame matching the Bronze schema."""
    schema = StructType([
        StructField("order_id", LongType(), False),
        StructField("customer_id", LongType(), True),
        StructField("order_date", DateType(), True),
        StructField("product_code", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("region_code", StringType(), True),
        StructField("status", StringType(), True),
        StructField("_ingested_at", TimestampType(), True),
    ])
    data = [
        (1001, 501, date(2026, 4, 6), "PROD-A", 5, 120.00, "UK", "completed", datetime(2026, 4, 6, 2, 0, 0)),
        (1002, 502, date(2026, 4, 6), "PROD-B", 2, 250.00, "UK", "pending", datetime(2026, 4, 6, 2, 0, 1)),
        (1003, 503, date(2026, 4, 6), "PROD-C", 10, 45.50, "EU", "completed", datetime(2026, 4, 6, 2, 0, 2)),
        (1004, 504, date(2026, 4, 6), "PROD-A", 0, 120.00, "UK", "cancelled", datetime(2026, 4, 6, 2, 0, 3)),  # invalid: qty=0
        (1001, 501, date(2026, 4, 6), "PROD-A", 5, 120.00, "UK", "completed", datetime(2026, 4, 6, 2, 0, 4)),  # duplicate
    ]
    return spark.createDataFrame(data, schema=schema)


@pytest.fixture
def clean_orders_df(spark):
    """Return a clean orders DataFrame with no duplicates or invalid rows."""
    schema = StructType([
        StructField("order_id", LongType(), False),
        StructField("customer_id", LongType(), True),
        StructField("order_date", DateType(), True),
        StructField("product_code", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("region_code", StringType(), True),
        StructField("status", StringType(), True),
        StructField("_ingested_at", TimestampType(), True),
    ])
    data = [
        (2001, 601, date(2026, 4, 6), "PROD-X", 3, 99.99, "uk", "Completed", datetime(2026, 4, 6, 3, 0, 0)),
        (2002, 602, date(2026, 4, 6), "PROD-Y", 7, 55.00, "eu", "pending", datetime(2026, 4, 6, 3, 0, 1)),
        (2003, 603, date(2026, 4, 6), "PROD-Z", 1, 999.00, "UK", "COMPLETED", datetime(2026, 4, 6, 3, 0, 2)),
    ]
    return spark.createDataFrame(data, schema=schema)


# ---------------------------------------------------------------------------
# Tests: Bronze Ingestion — Schema Validation
# ---------------------------------------------------------------------------

class TestSchemaValidation:

    def test_validate_schema_passes_with_correct_columns(self, spark, sample_orders_df):
        """validate_schema returns True when all expected columns are present."""
        from synapse.spark_notebooks.bronze_ingestion import validate_schema, SCHEMA_REGISTRY
        expected = SCHEMA_REGISTRY["orders"]
        result = validate_schema(sample_orders_df, expected, "orders")
        assert result is True

    def test_validate_schema_fails_with_missing_column(self, spark):
        """validate_schema returns False when a required column is missing."""
        from synapse.spark_notebooks.bronze_ingestion import validate_schema, SCHEMA_REGISTRY

        incomplete_schema = StructType([
            StructField("order_id", LongType(), False),
            StructField("customer_id", LongType(), True),
            # order_date is missing
        ])
        df = spark.createDataFrame([(1, 100)], schema=incomplete_schema)
        expected = SCHEMA_REGISTRY["orders"]
        result = validate_schema(df, expected, "orders")
        assert result is False

    def test_validate_schema_passes_with_extra_columns(self, spark, sample_orders_df):
        """validate_schema accepts DataFrames with extra columns beyond expected schema."""
        from synapse.spark_notebooks.bronze_ingestion import validate_schema, SCHEMA_REGISTRY

        df_extra = sample_orders_df.withColumn("extra_col", F.lit("extra"))
        expected = SCHEMA_REGISTRY["orders"]
        result = validate_schema(df_extra, expected, "orders")
        assert result is True


# ---------------------------------------------------------------------------
# Tests: Bronze Ingestion — Data Quality Checks
# ---------------------------------------------------------------------------

class TestBronzeDataQuality:

    def test_dq_checks_pass_on_valid_data(self, spark):
        """DQ checks pass when primary key is present and no duplicates."""
        from synapse.spark_notebooks.bronze_ingestion import data_quality_checks

        schema = StructType([StructField("order_id", LongType(), False)])
        df = spark.createDataFrame([(1001,), (1002,), (1003,)], schema=schema)
        metrics = data_quality_checks(df, "orders")
        assert metrics["dq_passed"] is True
        assert metrics["null_primary_key"] == 0
        assert metrics["duplicate_rows"] == 0
        assert metrics["row_count"] == 3

    def test_dq_checks_fail_on_duplicate_primary_key(self, spark):
        """DQ checks fail when there are duplicate primary keys."""
        from synapse.spark_notebooks.bronze_ingestion import data_quality_checks

        schema = StructType([StructField("order_id", LongType(), False)])
        df = spark.createDataFrame([(1001,), (1001,), (1003,)], schema=schema)
        metrics = data_quality_checks(df, "orders")
        assert metrics["dq_passed"] is False
        assert metrics["duplicate_rows"] == 1

    def test_dq_checks_fail_on_null_primary_key(self, spark):
        """DQ checks fail when primary key column contains nulls."""
        from synapse.spark_notebooks.bronze_ingestion import data_quality_checks

        schema = StructType([StructField("order_id", LongType(), True)])
        df = spark.createDataFrame([(1001,), (None,), (1003,)], schema=schema)
        metrics = data_quality_checks(df, "orders")
        assert metrics["dq_passed"] is False
        assert metrics["null_primary_key"] == 1


# ---------------------------------------------------------------------------
# Tests: Silver Transformation — Cleansing
# ---------------------------------------------------------------------------

class TestSilverCleansing:

    def test_cleanse_orders_normalises_status_to_uppercase(self, spark, clean_orders_df):
        """cleanse_orders normalises status to UPPERCASE."""
        from synapse.spark_notebooks.silver_transformation import cleanse_orders

        result = cleanse_orders(clean_orders_df)
        statuses = [row.status for row in result.select("status").collect()]
        assert all(s == s.upper() for s in statuses), f"Expected all uppercase, got: {statuses}"

    def test_cleanse_orders_normalises_region_code_to_uppercase(self, spark, clean_orders_df):
        """cleanse_orders normalises region_code to UPPERCASE."""
        from synapse.spark_notebooks.silver_transformation import cleanse_orders

        result = cleanse_orders(clean_orders_df)
        regions = [row.region_code for row in result.select("region_code").collect()]
        assert all(r == r.upper() for r in regions), f"Expected all uppercase, got: {regions}"

    def test_cleanse_orders_derives_total_value(self, spark, clean_orders_df):
        """cleanse_orders creates total_value = quantity * unit_price."""
        from synapse.spark_notebooks.silver_transformation import cleanse_orders

        result = cleanse_orders(clean_orders_df)
        rows = result.select("quantity", "unit_price", "total_value").collect()
        for row in rows:
            expected = round(row.quantity * row.unit_price, 2)
            assert abs(row.total_value - expected) < 0.01, f"total_value mismatch: {row}"

    def test_cleanse_orders_flags_invalid_rows(self, spark, sample_orders_df):
        """cleanse_orders marks rows with qty=0 as is_valid=False."""
        from synapse.spark_notebooks.silver_transformation import cleanse_orders

        result = cleanse_orders(sample_orders_df)
        invalid_rows = result.filter(F.col("quantity") == 0).collect()
        for row in invalid_rows:
            assert row.is_valid is False, f"Expected is_valid=False for qty=0, got: {row.is_valid}"

    def test_cleanse_orders_valid_rows_marked_valid(self, spark, clean_orders_df):
        """cleanse_orders marks rows with positive qty and non-null keys as is_valid=True."""
        from synapse.spark_notebooks.silver_transformation import cleanse_orders

        result = cleanse_orders(clean_orders_df)
        all_valid = result.filter(F.col("is_valid") == False).count()  # noqa: E712
        assert all_valid == 0, f"Expected 0 invalid rows, got {all_valid}"


# ---------------------------------------------------------------------------
# Tests: Silver Transformation — Deduplication
# ---------------------------------------------------------------------------

class TestDeduplication:

    def test_deduplicate_keeps_latest_record(self, spark, sample_orders_df):
        """deduplicate keeps only the most recent record per primary key."""
        from synapse.spark_notebooks.silver_transformation import deduplicate

        result = deduplicate(sample_orders_df, key_col="order_id", order_col="_ingested_at")
        order_ids = [row.order_id for row in result.select("order_id").collect()]
        assert len(order_ids) == len(set(order_ids)), "Duplicates found after deduplication"

    def test_deduplicate_row_count(self, spark, sample_orders_df):
        """deduplicate reduces 5 rows (with 1 duplicate) to 4 unique rows."""
        from synapse.spark_notebooks.silver_transformation import deduplicate

        result = deduplicate(sample_orders_df, key_col="order_id", order_col="_ingested_at")
        assert result.count() == 4, f"Expected 4 rows after dedup, got {result.count()}"

    def test_deduplicate_no_op_on_clean_data(self, spark, clean_orders_df):
        """deduplicate is a no-op when no duplicates exist."""
        from synapse.spark_notebooks.silver_transformation import deduplicate

        result = deduplicate(clean_orders_df, key_col="order_id", order_col="_ingested_at")
        assert result.count() == clean_orders_df.count()


# ---------------------------------------------------------------------------
# Tests: ADLS Gen2 Connector — Medallion Path Helpers
# ---------------------------------------------------------------------------

class TestADLSConnectorPaths:

    def test_get_bronze_path_format(self):
        """get_bronze_path returns correctly partitioned path."""
        with patch("pipelines.adls_connector.DataLakeServiceClient"), \
             patch("pipelines.adls_connector.DefaultAzureCredential"):
            from pipelines.adls_connector import ADLSGen2Connector
            connector = ADLSGen2Connector(account_name="testaccount")
            path = connector.get_bronze_path("dbo.orders", "2026-04-06")
            assert path == "dbo.orders/year=2026/month=04/day=06"

    def test_get_silver_path_format(self):
        """get_silver_path returns correct Delta path."""
        with patch("pipelines.adls_connector.DataLakeServiceClient"), \
             patch("pipelines.adls_connector.DefaultAzureCredential"):
            from pipelines.adls_connector import ADLSGen2Connector
            connector = ADLSGen2Connector(account_name="testaccount")
            path = connector.get_silver_path("orders")
            assert path == "delta/orders"

    def test_get_gold_path_format(self):
        """get_gold_path returns correct Gold materialised view path."""
        with patch("pipelines.adls_connector.DataLakeServiceClient"), \
             patch("pipelines.adls_connector.DefaultAzureCredential"):
            from pipelines.adls_connector import ADLSGen2Connector
            connector = ADLSGen2Connector(account_name="testaccount")
            path = connector.get_gold_path("vw_orders_daily_summary")
            assert path == "gold/vw_orders_daily_summary"

    def test_upload_file_raises_if_local_missing(self, tmp_path):
        """upload_file raises FileNotFoundError if local file does not exist."""
        with patch("pipelines.adls_connector.DataLakeServiceClient"), \
             patch("pipelines.adls_connector.DefaultAzureCredential"):
            from pipelines.adls_connector import ADLSGen2Connector
            connector = ADLSGen2Connector(account_name="testaccount")
            with pytest.raises(FileNotFoundError):
                connector.upload_file("/nonexistent/file.parquet", "bronze", "test/file.parquet")


# ---------------------------------------------------------------------------
# Tests: Pipeline Configuration
# ---------------------------------------------------------------------------

class TestPipelineConfig:

    def test_config_yaml_is_valid(self, tmp_path):
        """pipeline_config.yaml parses without errors."""
        import yaml
        config_path = (
            "D:/Personal_Docs_1/Teaching/Students/Mourya Teja/repo/"
            "Azure Data Engineer - Haystack/POC_Project/"
            "azure-synapse-data-pipeline-poc/config/pipeline_config.yaml"
        )
        with open(config_path) as f:
            config = yaml.safe_load(f)

        assert "azure" in config
        assert "storage" in config
        assert "synapse" in config
        assert "adf" in config
        assert "pipeline" in config
        assert config["pipeline"]["medallion"]["silver_format"] == "delta"
        assert config["pipeline"]["data_quality"]["null_threshold_pct"] == 5.0

    def test_source_tables_have_required_fields(self, tmp_path):
        """Each source table entry has required fields: name, primary_key, load_strategy."""
        import yaml
        config_path = (
            "D:/Personal_Docs_1/Teaching/Students/Mourya Teja/repo/"
            "Azure Data Engineer - Haystack/POC_Project/"
            "azure-synapse-data-pipeline-poc/config/pipeline_config.yaml"
        )
        with open(config_path) as f:
            config = yaml.safe_load(f)

        required_fields = {"name", "primary_key", "load_strategy"}
        for tbl in config.get("source_tables", []):
            missing = required_fields - set(tbl.keys())
            assert not missing, f"Source table {tbl.get('name')} missing fields: {missing}"
