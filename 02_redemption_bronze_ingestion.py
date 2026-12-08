# Databricks notebook source
json_path = "/Volumes/airline_catalog/loyalty/airline_files/member_redemptions_20240115.json"

# COMMAND ----------

redemption_raw_df = spark.read \
    .option("multiline", "true") \
    .json(json_path)

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

redemption_df = redemption_raw_df.select(
    col("member_id"),
    col("feed_date"),
    explode(col("redemptions")).alias("redemption")
)

# COMMAND ----------

redemption_flat_df = redemption_df.select(
    col("member_id"),
    col("feed_date"),
    col("redemption.txn_id").alias("txn_id"),
    col("redemption.txn_date").alias("txn_date"),
    col("redemption.partner").alias("partner"),
    col("redemption.miles_redeemed").alias("miles_redeemed"),
    col("redemption.status").alias("status")
)

# COMMAND ----------

redemption_flat_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("airline_catalog.loyalty.redemption_bronze")

# COMMAND ----------

from pyspark.sql.functions import *

redemption_df = spark.table(
    "airline_catalog.loyalty.redemption_bronze"
)

redemption_staging_df = redemption_df.select(
    col("member_id").cast("string").alias("Mem_Id"),
    to_date(col("feed_date"), "yyyyMMdd").alias("Feed_Dt"),
    col("txn_id").cast("string").alias("Txn_Id"),
    to_date(col("txn_date"), "yyyyMMdd").alias("Txn_Dt"),
    col("partner").cast("string").alias("Partner"),
    col("miles_redeemed").cast("int").alias("Miles_Redeemed"),
    upper(trim(col("status"))).alias("Status")
)

redemption_staging_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(
        "airline_catalog.loyalty.redemption_staging"
    )

member_df = spark.table(
    "airline_catalog.loyalty.airline_files1"
)

joined_df = member_df.alias("m").join(
    redemption_staging_df.alias("r"),
    col("m.Mem_Id") == col("r.Mem_Id"),
    "left"
).select(
    col("m.Name"),
    col("m.Mem_Id"),
    col("m.County"),
    col("m.TIER"),
    col("r.Txn_Id"),
    col("r.Txn_Dt"),
    col("r.Partner"),
    col("r.Miles_Redeemed"),
    col("r.Status")
)
validated_df = member_df.withColumn(
    "Error_Reason",
    concat_ws(
        ", ",
        when(
            col("Name").isNull() | (trim(col("Name")) == ""),
            lit("Name is NULL or empty")
        ),
        when(
            col("Mem_Id").isNull() | (trim(col("Mem_Id")) == ""),
            lit("Mem_Id is NULL or empty")
        ),
        when(
            col("Enroll_Dt").isNull(),
            lit("Enroll_Dt is NULL")
        )
    )
)

valid_df = validated_df.filter(
    col("Error_Reason") == ""
).drop("Error_Reason")

quarantine_df = validated_df.filter(
    col("Error_Reason") != ""
)