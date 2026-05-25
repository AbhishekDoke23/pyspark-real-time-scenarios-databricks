# Databricks notebook source
# MAGIC %md
# MAGIC **Scenario-5** A retail company maintains a product catalog in its data warehouse.
# MAGIC Product details such as name, category, and price may change over time due to rebranding, category updates, or pricing adjustments. To preserve historical data for accurate reporting and trend analysis, the company needs to implement a Slowly Changing Dimension (SCD) Type 2 mechanism in PySpark, ensuring old records are retained with effective date ranges while new versions are inserted as separate records.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Source customers table — simulates an operational system with customer records.
# MAGIC -- modifiedDate is the CDC column used to detect changes and order versions.
# MAGIC create table pyspark_cata.source.customers
# MAGIC (
# MAGIC   id string,
# MAGIC   email string,
# MAGIC   city string,
# MAGIC   country string,
# MAGIC   modifiedDate Timestamp
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into pyspark_cata.source.customers
# MAGIC values
# MAGIC ('1', 'john.doe@example.com', 'New York', 'IND', current_timestamp()),
# MAGIC ('6', 'jane.smith@example.com', 'London', 'UK', current_timestamp())

# COMMAND ----------

# MAGIC %sql
# MAGIC select *
# MAGIC from pyspark_cata.source.customers

# COMMAND ----------

# Idempotent DimCustomers creation — only create on first run.
# On first run: creates DimCustomers with SCD Type 2 tracking columns added:
#   startTime   = current_timestamp (when this version became active)
#   endTime     = '3000-01-01'      (sentinel value = no end date = currently active)
#   active      = 'Y'               (flag marking this as the current active version)
if spark.catalog.tableExists("pyspark_cata.source.DimCustomers"):
    pass
else:
    spark.sql("""
              create table pyspark_cata.source.DimCustomers
              select *,
                     current_timestamp() as startTime,
                     CAST('3000-01-01' as TIMESTAMP) as endTime,
                     'Y' as active
              from pyspark_cata.source.customers
              """)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from pyspark_cata.source.DimCustomers

# COMMAND ----------

# MAGIC %md
# MAGIC #### SCD TYPE-2

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# Read source and deduplicate — keep only the latest record per customer id.
# This handles cases where a customer was updated multiple times in the same batch.
df = spark.sql("select * from pyspark_cata.source.customers")
df = df.withColumn("dedup", row_number().over(Window.partitionBy("id").orderBy(desc("modifiedDate"))))\
                    .drop("dedup")
df = df.filter(col("dedup") == 1)

df.createOrReplaceTempView("srctemp")

# Add SCD Type 2 tracking columns to the source before the MERGE:
#   startTime = current_timestamp (this new version is active from now)
#   endTime   = '3000-01-01'      (no end date yet = currently active)
#   active    = 'Y'               (this is the active version)
df = spark.sql("""
              select *,
                     current_timestamp() as startTime,
                     CAST('3000-01-01' as TIMESTAMP) as endTime,
                     'Y' as active
              from srctemp
              """)

df.createOrReplaceTempView("src")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from src

# COMMAND ----------

# MAGIC %md
# MAGIC ####MERGE-1 Marking the updated records as expired

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MERGE-1: Expire changed records (SCD Type 2 — Step 1 of 2).
# MAGIC -- Match condition: same customer id AND target record is currently active (active = 'Y').
# MAGIC -- WHEN MATCHED AND any attribute changed (email, city, country, or modifiedDate):
# MAGIC --   Set endTime = current_timestamp (record when this version expired).
# MAGIC --   Set active = 'N' (mark as historical — no longer the active version).
# MAGIC -- After this MERGE, changed rows are expired but the new version is NOT yet inserted.
# MAGIC -- MERGE-2 handles the insertion of the new active version.
# MAGIC MERGE INTO pyspark_cata.source.DimCustomers as trg
# MAGIC USING src as src
# MAGIC ON trg.id = src.id
# MAGIC AND trg.active = 'Y'
# MAGIC
# MAGIC WHEN MATCHED AND src.email <> trg.email
# MAGIC OR src.city <> trg.city
# MAGIC OR src.country <> trg.country
# MAGIC OR src.modifiedDate <> trg.modifiedDate
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC trg.endTime = current_timestamp(),
# MAGIC trg.active = 'N'

# COMMAND ----------

# MAGIC %md
# MAGIC ####MERGE-2  Inserting New + Updated Records

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MERGE-2: Insert new and updated records (SCD Type 2 — Step 2 of 2).
# MAGIC -- Match condition: same customer id AND target is currently active (active = 'Y').
# MAGIC -- Because MERGE-1 already set active = 'N' for changed rows, those rows no longer
# MAGIC -- match this condition — so updated customers fall into WHEN NOT MATCHED and are INSERTED
# MAGIC -- as brand-new rows with startTime = now, endTime = 3000-01-01, active = 'Y'.
# MAGIC -- Truly new customers (no existing row at all) also fall into WHEN NOT MATCHED.
# MAGIC -- Result: the table now has BOTH the expired old version AND the new active version
# MAGIC -- for any changed customer — giving us full history.
# MAGIC MERGE INTO pyspark_cata.source.DimCustomers as trg
# MAGIC USING src as src
# MAGIC ON src.id = trg.id
# MAGIC AND trg.active = 'Y'
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from pyspark_cata.source.DimCustomers

# COMMAND ----------
