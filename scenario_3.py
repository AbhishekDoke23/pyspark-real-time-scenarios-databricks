# Databricks notebook source
# MAGIC %md
# MAGIC **Scenario-3**
# MAGIC An e-commerce platform receives customer order details from its mobile application in JSON format through a streaming pipeline. The JSON contains nested fields such as customer information, payment details, and a list of purchased items. To store and analyze this data efficiently in a data warehouse, the nested structure must be flattened into a tabular format using PySpark, ensuring all relevant attributes are readily accessible for reporting and analytics.

# COMMAND ----------

# Read nested JSON with multiLine=True — the JSON file spans multiple lines (pretty-printed).
# inferSchema=True detects nested StructType and ArrayType fields automatically.
df = spark.read.format("json")\
                .option("inferSchema", "true")\
                .option("multiLine", "true")\
                .load("/Volumes/pyspark_cata/source/db_volume/jsonData/")
display(df)

# COMMAND ----------

# Print the schema to understand the nested structure before flattening.
# Look for StructType (nested objects) and ArrayType (arrays/lists) fields.
df.schema

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

# STEP 1 — Flatten nested STRUCT fields using dot notation:
# "customer.customer_id" extracts the customer_id field from the nested customer struct.
# "customer.email", "customer.location" — same pattern for other nested fields.
# drop("customer") removes the original nested struct column after extracting its fields.
df_cust = df.select("customer.customer_id", "customer.email", "customer.location", "*").drop("customer")

# STEP 2 — Explode ARRAY fields to create one row per array element:
# explode("delivery_updates") — if a row has 3 delivery updates, it becomes 3 rows.
# explode("items") — if a row has 2 items, it becomes 2 rows.
# Chaining two explodes multiplies rows: 3 delivery_updates x 2 items = 6 rows per order.
# This is the standard pattern for flattening JSON arrays into a relational tabular format.
df_cust_upd = df_cust.withColumn("delivery_updates", explode("delivery_updates"))\
                     .withColumn("items", explode("items"))\
                     .select("*")

display(df_cust_upd)
