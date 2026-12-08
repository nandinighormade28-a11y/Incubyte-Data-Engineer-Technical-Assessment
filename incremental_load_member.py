# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.window import Window

source_df = spark.table(
    "airline_catalog.loyalty.airline_files1"
)

# Standardize country values
source_df = source_df.withColumn(
    "County",
    upper(trim(col("County")))
)

# Define window for each member
window_spec = Window.partitionBy("Mem_Id").orderBy(
    col("Flight_Dt").desc_nulls_last()
)

# Keep only the latest record for each member
latest_member_df = (
    source_df
    .withColumn("row_num", row_number().over(window_spec))
    .filter(col("row_num") == 1)
    .drop("row_num")
)
