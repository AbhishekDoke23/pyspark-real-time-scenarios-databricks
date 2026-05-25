# Databricks notebook source
# MAGIC %md
# MAGIC **Scenario-4** In a large-scale data processing project, multiple PySpark notebooks require the same set of custom transformation functions, such as date formatting, null handling, and data validation. Instead of duplicating the code across notebooks, a Python class is created to store these reusable functions. This ensures consistency, reduces maintenance effort, and improves code readability across the project.

# COMMAND ----------

# MAGIC %md
# MAGIC ###Python Class

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# DataValidation class — encapsulates reusable PySpark transformation functions.
# Benefits of using a class:
#   1. Reusability: import and use across multiple notebooks without copy-pasting.
#   2. Consistency: all notebooks use the same dedup/null logic — no divergence.
#   3. Maintainability: fix a bug in one place, all notebooks benefit automatically.
#   4. Testability: class methods can be unit-tested independently.
class DataValidation:

  def __init__(self, df):
      # Store the DataFrame as an instance variable so all methods can access it.
      self.df = df

  def dedup(self, keyCol, cdcCol):
      # Deduplicate rows by keeping only the latest record per key.
      # keyCol  — the natural key column (e.g., order_id, product_id)
      # cdcCol  — the change data capture column used to determine recency (e.g., order_date, updatedDate)
      # Window.partitionBy(keyCol)  — group rows by the natural key
      # orderBy(desc(cdcCol))       — within each group, order by most recent CDC column first
      # row_number() == 1           — keep only the first (most recent) row per key
      df = self.df.withColumn("dedup", row_number().over(Window.partitionBy(keyCol).orderBy(desc(cdcCol))))
      df = df.filter(col("dedup") == 1).drop("dedup")
      return df

  def removeNulls(self, nullCol):
      # Remove rows where the specified column is NULL.
      # isNotNull() is the PySpark equivalent of SQL "WHERE nullCol IS NOT NULL".
      df = self.df.filter(col(nullCol).isNotNull())
      return df

# COMMAND ----------

# Sample DataFrame with a duplicate order_id=1 (two rows with different dates).
# The dedup() method should keep only the row with the latest order_date.
df = spark.createDataFrame(
    [("1", "2020-01-01", 100), ("2", "2020-01-02", 200), ("3", "2020-01-03", 300), ("1", "2020-02-01", 200)],
    ["order_id", "order_date", "amount"]
)
display(df)

# COMMAND ----------

# Instantiate the DataValidation class with the DataFrame.
# The class stores df internally — all method calls operate on this DataFrame.
cls_obj = DataValidation(df)

# COMMAND ----------

# Call dedup() — deduplicate by order_id, keeping the row with the latest order_date.
# order_id=1 has two rows (2020-01-01 and 2020-02-01) — only 2020-02-01 is kept.
df_dedup = cls_obj.dedup("order_id", "order_date")
display(df_dedup)
