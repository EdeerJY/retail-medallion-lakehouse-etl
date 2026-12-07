# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from datetime import datetime

# 1. Definición de esquema explícito (buena práctica en ingeniería de datos)
sales_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("transaction_date", StringType(), True),
    StructField("store_id", StringType(), True),
    StructField("sku_code", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True)
])

# 2. Datos crudos simulados con anomalías reales (duplicados, nulos, formatos sucios)
raw_data = [
    ("TRX-1001", "2026-12-01", "LIMA-SUR-01", " sku-001 ", "Arroz Extra 5kg", "abarrotes", 2, 22.50),
    ("TRX-1001", "2026-12-01", "LIMA-SUR-01", " sku-001 ", "Arroz Extra 5kg", "abarrotes", 2, 22.50),  # Duplicado exacto
    ("TRX-1002", "2026-12-01", "LIMA-NORTE-02", "SKU-002", "Aceite Vegetal 1L", "ABARROTES", 1, 11.90),
    ("TRX-1003", "2026-12-02", "LIMA-SUR-01", "SKU-003", "Leche Evaporada Pack", "Lacteos ", 3, 24.00),
    ("TRX-1004", "2026-12-02", "CALLAO-01", None, "Producto Sin SKU", "Abarrotes", 1, 15.00),          # Nulo crítico (cuarentena)
    ("TRX-1005", "2026-12-02", "LIMA-ESTE-01", "sku-004", "Detergente 2.5kg", "Limpieza", -2, 28.00),    # Cantidad negativa (cuarentena)
    ("TRX-1006", "2026-12-03", "LIMA-NORTE-02", "SKU-002", "Aceite Vegetal 1L", "abarrotes", 4, 11.90),
    ("TRX-1007", "2026-12-03", "LIMA-SUR-01", "SKU-005", "Atún Filete 170g", "Conservas", 5, None)       # Precio nulo (cuarentena)
]

df_raw = spark.createDataFrame(raw_data, schema=sales_schema)

# 3. Enriquecimiento Bronze con columnas de auditoría y linaje
df_bronze = (
    df_raw
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_system", F.lit("POS_RETAIL_LEGACY"))
    .withColumn("_batch_date", F.lit(datetime.now().strftime("%Y-%m-%d")))
)

# 4. Escritura en formato Delta Lake (Capa Bronze)
(
    df_bronze.write
    .format("delta")
    .mode("append")
    .saveAsTable("bronze.retail_sales_raw")
)

display(spark.table("bronze.retail_sales_raw"))