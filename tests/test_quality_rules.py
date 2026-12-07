import pytest
from pyspark.sql import SparkSession
from src.quality_rules import (
    standardize_sales,
    deduplicate_transactions,
    split_valid_and_quarantine,
)


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("retail-etl-unit-tests")
        .getOrCreate()
    )


def test_medallion_quality_flow(spark):
    data = [
        ("trx-01", "2026-12-01", "lima-01", " sku-10 ", "arroz", "abarrotes", 2, 10.0, "2026-12-01 10:00:00"),
        ("trx-01", "2026-12-01", "lima-01", " sku-10 ", "arroz", "abarrotes", 2, 10.0, "2026-12-01 09:00:00"),
        ("trx-02", "2026-12-01", "lima-01", None, "sin sku", "abarrotes", 1, 15.0, "2026-12-01 10:00:00"),
        ("trx-03", "2026-12-01", "lima-01", "sku-20", "aceite", "abarrotes", -3, 12.0, "2026-12-01 10:00:00"),
    ]
    cols = [
        "transaction_id", "transaction_date", "store_id", "sku_code",
        "product_name", "category", "quantity", "unit_price", "_ingested_at"
    ]
    df = spark.createDataFrame(data, cols)

    df_std = standardize_sales(df)
    df_dedup = deduplicate_transactions(df_std)
    df_clean, df_quarantine = split_valid_and_quarantine(df_dedup)

    assert df_dedup.count() == 3
    assert df_clean.count() == 1
    assert df_quarantine.count() == 2
    assert df_clean.collect()[0]["total_amount"] == 20.0