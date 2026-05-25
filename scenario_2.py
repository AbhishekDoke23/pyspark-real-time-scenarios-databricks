# Databricks notebook source
# MAGIC %md
# MAGIC **Scenario-2**
# MAGIC A retail company receives daily sales transaction files from multiple store locations in an Azure Data Lake folder. Instead of reprocessing all historical data every day, the data engineering team uses Spark Structured Streaming to incrementally load only the newly arrived files into a Delta table. This ensures timely updates to analytics dashboards while optimizing compute costs and processing time.

# COMMAND ----------

# MAGIC %md
# MAGIC ####Streaming Query

# COMMAND ----------

# Schema defined explicitly — required for Structured Streaming (inferSchema not supported in streaming).
my_schema = """
                order_id INT,
                customer_id INT,
                order_date DATE,
                amount DOUBLE
    """

# COMMAND ----------

# Batch read for comparison — reads ALL files in the folder at once.
# Use this to verify data before switching to streaming mode.
df_batch = spark.read.format("csv")\
        .option("header", "true")\
        .schema(my_schema)\
        .load("/Volumes/pyspark_cata/source/db_volume/streamSource/")
display(df_batch)

# COMMAND ----------

# STRUCTURED STREAMING READ — readStream instead of read.
# Spark monitors the source folder continuously (or on trigger).
# Only NEW files added after the last checkpoint are processed — not all historical files.
# This is the key difference from batch: readStream tracks what has already been processed.
df = spark.readStream.format("csv")\
        .option("header", "true")\
        .schema(my_schema)\
        .load("/Volumes/pyspark_cata/source/db_volume/streamSource/")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Streaming Output

# COMMAND ----------

# STREAMING WRITE to Delta:
# checkpointLocation — stores the state of the stream (which files have been processed).
#   If the pipeline restarts, Spark reads the checkpoint to resume from where it left off.
#   Without a checkpoint, Spark would reprocess all files from the beginning.
# mergeSchema=True — allows new columns in incoming files to be added to the Delta table automatically.
# trigger(once=True) — process all available new data in one micro-batch, then stop.
#   This is the "incremental batch" pattern: run on a schedule (e.g., daily cron job),
#   process only new files, then shut down. Cost-efficient alternative to always-on streaming.
df.writeStream.format("delta")\
        .option("checkpointLocation","/Volumes/pyspark_cata/source/db_volume/streamSink/checkpoint")\
        .option("mergeSchema", "True")\
        .trigger(once=True)\
        .start("/Volumes/pyspark_cata/source/db_volume/streamSink/data")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * from delta.`/Volumes/pyspark_cata/source/db_volume/streamSink/data/`
