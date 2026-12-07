# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# 1. Lectura desde la capa Silver limpia
df_silver = spark.table("silver.retail_sales_clean")

# 2. Tabla Gold 1: Desempeño por SKU y Categoría (Snapshot analítico)
df_gold_sku = (
    df_silver
    .groupBy("sku_code", "product_name", "category")
    .agg(
        F.sum("quantity").alias("total_units_sold"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.countDistinct("store_id").alias("active_stores"),
        F.count("transaction_id").alias("total_orders")
    )
    .withColumn("_updated_at", F.current_timestamp())
    .orderBy(F.col("total_revenue").desc())
)

(
    df_gold_sku.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold.product_category_performance")
)

# 3. Tabla Gold 2: KPIs diarios por tienda (Carga inicial - Versión 0)
df_gold_store_initial = (
    df_silver
    .groupBy("transaction_date", "store_id")
    .agg(
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.sum("quantity").alias("total_units"),
        F.count("transaction_id").alias("total_transactions"),
        F.round(F.avg("total_amount"), 2).alias("avg_ticket")
    )
    .withColumn("_updated_at", F.current_timestamp())
)

(
    df_gold_store_initial.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold.daily_store_kpis")
)

# 4. Simulación de lote incremental / datos tardíos (1 actualización + 1 inserción nueva)
incremental_schema = StructType([
    StructField("transaction_date", StringType(), True),
    StructField("store_id", StringType(), True),
    StructField("total_revenue", DoubleType(), True),
    StructField("total_units", IntegerType(), True),
    StructField("total_transactions", IntegerType(), True),
    StructField("avg_ticket", DoubleType(), True)
])

late_data = [
    ("2026-12-01", "LIMA-SUR-01", 67.50, 3, 2, 33.75),  # Actualiza registro existente
    ("2026-12-03", "CALLAO-01", 85.00, 5, 1, 85.00)     # Inserta nueva tienda/fecha
]

df_incremental = (
    spark.createDataFrame(late_data, schema=incremental_schema)
    .withColumn("transaction_date", F.to_date("transaction_date", "yyyy-MM-dd"))
    .withColumn("_updated_at", F.current_timestamp())
)

df_incremental.createOrReplaceTempView("vw_store_kpis_updates")

# 5. Upsert transaccional ACID con MERGE INTO (Genera Versión 1)
spark.sql("""
    MERGE INTO gold.daily_store_kpis AS target
    USING vw_store_kpis_updates AS source
    ON target.transaction_date = source.transaction_date
       AND target.store_id = source.store_id
    WHEN MATCHED THEN
        UPDATE SET
            target.total_revenue = source.total_revenue,
            target.total_units = source.total_units,
            target.total_transactions = source.total_transactions,
            target.avg_ticket = source.avg_ticket,
            target._updated_at = source._updated_at
    WHEN NOT MATCHED THEN
        INSERT (transaction_date, store_id, total_revenue, total_units, total_transactions, avg_ticket, _updated_at)
        VALUES (source.transaction_date, source.store_id, source.total_revenue, source.total_units, source.total_transactions, source.avg_ticket, source._updated_at)
""")

# 6. Verificación de resultados, historial de transacciones y Time Travel
print("--- KPIs Actualizados (Versión Actual) ---")
display(spark.table("gold.daily_store_kpis").orderBy("transaction_date", "store_id"))

print("--- Auditoría Delta Lake (DESCRIBE HISTORY) ---")
display(spark.sql("DESCRIBE HISTORY gold.daily_store_kpis"))

print("--- Consulta Time Travel (Estado original antes del MERGE: VERSION AS OF 0) ---")
display(spark.sql("SELECT * FROM gold.daily_store_kpis VERSION AS OF 0 ORDER BY transaction_date, store_id"))