from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def standardize_sales(df: DataFrame) -> DataFrame:
    """Estandariza identificadores, fechas y categorías según reglas de conformidad."""
    return (
        df.withColumn("transaction_id", F.upper(F.trim(F.col("transaction_id"))))
        .withColumn("transaction_date", F.to_date(F.trim(F.col("transaction_date")), "yyyy-MM-dd"))
        .withColumn("store_id", F.upper(F.trim(F.col("store_id"))))
        .withColumn("sku_code", F.upper(F.trim(F.col("sku_code"))))
        .withColumn("product_name", F.initcap(F.trim(F.col("product_name"))))
        .withColumn("category", F.upper(F.trim(F.col("category"))))
    )


def deduplicate_transactions(df: DataFrame) -> DataFrame:
    """Elimina duplicados por transaction_id conservando la ingesta más reciente."""
    window_spec = Window.partitionBy("transaction_id").orderBy(F.col("_ingested_at").desc())
    return (
        df.withColumn("_row_num", F.row_number().over(window_spec))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def split_valid_and_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Separa registros válidos hacia Silver y envía anomalías a cuarentena con diagnóstico."""
    df_checked = df.withColumn(
        "_dq_error_reason",
        F.concat_ws(
            "; ",
            F.when(F.col("sku_code").isNull() | (F.col("sku_code") == ""), "MISSING_SKU"),
            F.when(F.col("transaction_date").isNull(), "INVALID_DATE"),
            F.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "INVALID_QUANTITY"),
            F.when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "MISSING_OR_INVALID_PRICE"),
        ),
    )

    df_clean = (
        df_checked.filter(F.col("_dq_error_reason") == "")
        .drop("_dq_error_reason")
        .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    )

    df_quarantine = df_checked.filter(F.col("_dq_error_reason") != "")
    return df_clean, df_quarantine