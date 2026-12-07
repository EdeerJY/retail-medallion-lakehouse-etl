# Retail Medallion Lakehouse ETL (`PySpark` + `Delta Lake` + `ISO/IEC 25012`)

![PySpark ETL CI Pipeline](https://github.com/EdeerJY/retail-medallion-lakehouse-etl/actions/workflows/ci_pipeline.yml/badge.svg)
![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-3.5-orange?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-ACID_%7C_Time_Travel-00ADD8)

Pipeline de Ingeniería de Datos *end-to-end* diseñado sobre **Databricks** bajo la arquitectura **Medallion (Bronze – Silver – Gold)** para la ingesta, depuración y modelado analítico de ventas e inventario en el sector **Retail**. 

El proyecto implementa controles automatizados de calidad de datos alineados a la norma **ISO/IEC 25012**, aislamiento de registros corruptos mediante **patrón de cuarentena**, cargas incrementales idempotentes con **`Delta MERGE`** y auditoría histórica mediante ***Time Travel***.

---

## Arquitectura del Pipeline

```mermaid
flowchart LR
    A[POS Retail Legacy<br/>Raw Batch] -->|Ingesta + Linaje| B[(Bronze Layer<br/>bronze.retail_sales_raw)]
    B -->|Estandarización +<br/>Deduplicación Window| C{Validación Calidad<br/>ISO/IEC 25012}
    C -->|Registros Válidos| D[(Silver Clean<br/>silver.retail_sales_clean)]
    C -->|Anomalías + Motivo| E[(Silver Quarantine<br/>silver.retail_sales_quarantine)]
    D -->|Agregaciones KPI| F[(Gold Layer<br/>gold.product_category_performance)]
    D -->|Upsert ACID<br/>MERGE INTO| G[(Gold Layer<br/>gold.daily_store_kpis)]
    G -.->|Auditoría| H[DESCRIBE HISTORY &<br/>VERSION AS OF]
