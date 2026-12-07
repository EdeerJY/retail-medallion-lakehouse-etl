# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Lectura desde la capa Bronze
df_bronze = spark.table("bronze.retail_sales_raw")
total_bronze = df_bronze.count()

# 2. Estandarización de formatos, tipos y limpieza de espacios (Conformidad ISO 25012)
df_standardized = (
    df_bronze
    .withColumn("transaction_id", F.upper(F.trim(F.col("transaction_id"))))
    .withColumn("transaction_date", F.to_date(F.trim(F.col("transaction_date")), "yyyy-MM-dd"))
    .withColumn("store_id", F.upper(F.trim(F.col("store_id"))))
    .withColumn("sku_code", F.upper(F.trim(F.col("sku_code"))))
    .withColumn("product_name", F.initcap(F.trim(F.col("product_name"))))
    .withColumn("category", F.upper(F.trim(F.col("category"))))
)

# 3. Deduplicación por llave de negocio conservando la ingesta más reciente (Unicidad ISO 25012)
window_spec = Window.partitionBy("transaction_id").orderBy(F.col("_ingested_at").desc())

df_dedup = (
    df_standardized
    .withColumn("_row_num", F.row_number().over(window_spec))
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")
)

unique_count = df_dedup.count()
duplicates_removed = total_bronze - unique_count

# 4. Evaluación de reglas de calidad de datos (Completitud y Validez)
df_validated = df_dedup.withColumn(
    "_dq_error_reason",
    F.concat_ws(
        "; ",
        F.when(F.col("sku_code").isNull() | (F.col("sku_code") == ""), "MISSING_SKU"),
        F.when(F.col("transaction_date").isNull(), "INVALID_DATE"),
        F.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "INVALID_QUANTITY"),
        F.when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "MISSING_OR_INVALID_PRICE")
    )
)

# 5. Separación entre registros válidos (Silver Clean) y anomalías (Silver Quarantine)
df_silver_clean = (
    df_validated
    .filter(F.col("_dq_error_reason") == "")
    .drop("_dq_error_reason")
    .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("_processed_at", F.current_timestamp())
)

df_quarantine = (
    df_validated
    .filter(F.col("_dq_error_reason") != "")
    .withColumn("_quarantined_at", F.current_timestamp())
)

# 6. Persistencia idempotente en tablas Delta Lake
(
    df_silver_clean.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.retail_sales_clean")
)

(
    df_quarantine.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.retail_sales_quarantine")
)

# 7. Reporte de métricas de calidad ISO/IEC 25012
clean_count = df_silver_clean.count()
quarantine_count = df_quarantine.count()

print("=== REPORTE DE CALIDAD DE DATOS (ISO/IEC 25012) ===")
print(f"Registros leídos en Bronze : {total_bronze}")
print(f"Duplicados eliminados      : {duplicates_removed} (Unicidad: {round((unique_count / total_bronze) * 100, 2)}%)")
print(f"Registros válidos (Silver) : {clean_count} (Validez: {round((clean_count / unique_count) * 100, 2)}%)")
print(f"Registros en Cuarentena    : {quarantine_count}")

print("\n--- Tabla Limpia: silver.retail_sales_clean ---")
display(spark.table("silver.retail_sales_clean"))

print("\n--- Tabla de Auditoría: silver.retail_sales_quarantine ---")
display(spark.table("silver.retail_sales_quarantine"))