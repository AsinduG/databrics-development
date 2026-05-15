# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS dev.bronze.Country_schema_location;
# MAGIC CREATE VOLUME IF NOT EXISTS dev.bronze.Country_checkpoint;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS dev.bronze.country;

# COMMAND ----------

# MAGIC %skip
# MAGIC %sql
# MAGIC ALTER TABLE dev.bronze.country
# MAGIC SET TBLPROPERTIES (delta.enableChangeDataFeed = true)

# COMMAND ----------

from pyspark.sql.functions import current_timestamp


df = spark.readStream.format('cloudFiles')\
    .option('header', 'true')\
    .option('inferSchema', 'true')\
    .option("cloudFiles.schemaLocation", "/Volumes/dev/bronze/Country_schema_location/")\
    .option("cloudFiles.InferSchema", "true")\
    .option("cloudFiles.maxFilesPerTrigger", "100")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns") \
    .load('/Volumes/dev/landing/landing_bucket/Country/')

df = df.withColumn('load_date', current_timestamp())

df.writeStream\
    .format("delta")\
    .option("checkpointLocation", "/Volumes/dev/bronze/Country_checkpoint/")\
    .option("mergeSchema", "true")\
    .trigger(availableNow=True)\
    .table("dev.bronze.country")


    # .option("cloudFiles.maxBytesPerTrigger", "1000000")\
    # .option("cloudFiles.maxBytesPerPartition", "1000000")\
    # .option("cloudFiles.maxPartitionsPerTrigger", "1")\
        # cloudFiles.maxBytesPerPartition
