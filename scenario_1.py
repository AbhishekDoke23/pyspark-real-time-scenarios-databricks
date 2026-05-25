# Databricks notebook source
# MAGIC %md
# MAGIC **Scenario-1**
# MAGIC A retail company receives daily updates for its product catalog, including new products, price changes, and discontinued items. Instead of overwriting the entire catalog or simply appending new records, they need to upsert the incoming data-updating existing products with the latest information and inserting new products-ensuring the catalog remains accurate and up-to-date in real-time.

# COMMAND ----------

# MAGIC %md
# MAGIC ####**Querying Source**

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from pyspark_cata.source.products

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import *

# COMMAND ----------

df = spark.sql("select * from pyspark_cata.source.products")

# DEDUPLICATION using Window function:
# A product may appear multiple times in the source if it was updated multiple times.
# We keep only the LATEST version of each product using row_number().
# Window.partitionBy("id")         — group rows by product id
# orderBy(desc("updatedDate"))     — within each group, order by most recent update first
# row_number() == 1                — keep only the first row (most recent) per product
df = df.withColumn("dedup", row_number().over(Window.partitionBy("id").orderBy(desc("updatedDate"))))
df = df.filter(col("dedup") == 1).drop("dedup")
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ####Upserts

# COMMAND ----------

# DBTITLE 1,Upserts

from delta.tables import DeltaTable

# UPSERT PATTERN (Incremental Load vs Initial Load):
# Check if the Delta sink already has data.
# If YES  → use DeltaTable MERGE to upsert (update existing + insert new).
# If NO   → write the full DataFrame as the initial Delta table.

if len(dbutils.fs.ls("/Volumes/pyspark_cata/source/db_volume/products_sink/")) > 0:

    # INCREMENTAL LOAD — Delta MERGE (upsert):
    # DeltaTable.forPath() creates a reference to the existing Delta table.
    dlt_obj = DeltaTable.forPath(spark, "/Volumes/pyspark_cata/source/db_volume/products_sink/")

    dlt_obj.alias("trg").merge(
        df.alias("src"),
        "src.id = trg.id")\ # Match condition: same product id in source and target
        .whenMatchedUpdateAll(condition="src.updatedDate >= trg.updatedDate")\ # Update only if source is newer
        .whenNotMatchedInsertAll()\ # Insert brand-new products that don't exist in target
        .execute()
    print("This is upserting now")

else:
    # INITIAL LOAD — write the full deduplicated DataFrame as the first Delta table.
    df.write.format("delta")\
        .mode("overwrite")\
        .save("/Volumes/pyspark_cata/source/db_volume/products_sink/")

# COMMAND ----------

# DBTITLE 1,Cell 6
# MAGIC %sql
# MAGIC SELECT * FROM delta.`/Volumes/pyspark_cata/source/db_volume/products_sink/`
