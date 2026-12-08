# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS airline_catalog;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS airline_catalog.loyalty;
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC airline_catalog.loyalty.airline_files;

# COMMAND ----------


member_path = "/Volumes/airline_catalog/loyalty/airline_files/member_data.txt.txt"

from pyspark.sql.functions import *
from pyspark.sql.types import *

raw_df = spark.read.text(member_path)

# COMMAND ----------

split_df = raw_df.select(
    split(col("value"), "\\|").alias("data")
)

# COMMAND ----------

from pyspark.sql.functions import *

member_df = (
    split_df
    .filter(col("data")[1] == "D")
    .select(
        trim(col("data")[2]).alias("Name"),
        trim(col("data")[3]).alias("Mem_Id"),
        trim(col("data")[4]).alias("Enroll_Dt"),
        trim(col("data")[5]).alias("Flight_Dt"),
        trim(col("data")[6]).alias("TIER"),
        trim(col("data")[7]).alias("Agent_Name"),
        trim(col("data")[8]).alias("State"),
        trim(col("data")[9]).alias("County"),
        trim(col("data")[10]).alias("DOB"),
        trim(col("data")[11]).alias("Flag")
    )
    .filter(
        col("Name").isNotNull() & (col("Name") != "") &
        col("Mem_Id").isNotNull() & (col("Mem_Id") != "") &
        col("Enroll_Dt").isNotNull() & (col("Enroll_Dt") != "")
    )
)

display(member_df)
    

# COMMAND ----------

member_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("airline_catalog.loyalty.airline_files1")

# COMMAND ----------

from pyspark.sql.functions import *

member_df = spark.table(
    "airline_catalog.loyalty.airline_files1"
)
display(member_df)

# COMMAND ----------

from pyspark.sql.functions import col, trim, upper, to_date

# Convert data types
member_df = member_df.select(
    col("Name").cast("string"),
    col("Mem_Id").cast("string"),
    to_date(col("Enroll_Dt"), "yyyyMMdd").alias("Enroll_Dt"),
    to_date(col("Flight_Dt"), "yyyyMMdd").alias("Flight_Dt"),
    col("TIER").cast("string"),
    col("Agent_Name").cast("string"),
    col("State").cast("string"),
    col("County").cast("string"),
    to_date(col("DOB"), "MMddyyyy").alias("DOB"),
    col("FLAG").cast("string")
)

# Get all distinct country codes
countries = [
    row["County"]
    for row in member_df
        .select(upper(trim(col("County"))).alias("County"))
        .filter(col("County").isNotNull())
        .distinct()
        .collect()
]

# Create a separate table for every country
for country in countries:

    country_df = member_df.filter(
        upper(trim(col("County"))) == country
    )

    table_suffix = country.lower()

    target_table = f"airline_catalog.loyalty.member_{table_suffix}"

    country_df.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable(target_table)

    print(f"Created table: {target_table}")

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

country_tables = [
    "member_ind",
    "member_usa",
    "member_phil",
    "member_can",
    "member_au"
]

for table_name in country_tables:

    table_path = f"airline_catalog.loyalty.{table_name}"

    df = spark.table(table_path)

    converted_df = df.select(
        col("Name").cast("string").alias("Name"),
        col("Mem_Id").cast("string").alias("Mem_Id"),

        to_date(col("Enroll_Dt"), "yyyyMMdd").alias("Enroll_Dt"),
        to_date(col("Flight_Dt"), "yyyyMMdd").alias("Flight_Dt"),

        col("TIER").cast("string").alias("TIER"),
        col("Agent_Name").cast("string").alias("Agent_Name"),
        col("State").cast("string").alias("State"),
        col("County").cast("string").alias("County"),

        to_date(col("DOB"), "MMddyyyy").alias("DOB"),

        col("FLAG").cast("string").alias("FLAG")
    )

    converted_df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(table_path)

    print(f"Data types converted for {table_name}")

# COMMAND ----------

from pyspark.sql.functions import *

country_tables = [
    "member_ind",
    "member_usa",
    "member_phil",
    "member_can",
    "member_au"
]

for table_name in country_tables:

    table_path = f"airline_catalog.loyalty.{table_name}"

    df = spark.table(table_path)

    derived_df = (
        df
        # Calculate member age
        .withColumn(
            "Age",
            floor(months_between(current_date(), col("DOB")) / 12).cast("int")
        )

        # Identify stale members
        .withColumn(
            "Stale_Member",
            when(
                col("Flight_Dt").isNull(),
                None
            ).when(
                datediff(current_date(), col("Flight_Dt")) > 90,
                "Y"
            ).otherwise("N")
        )
    )

    derived_df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(table_path)

    print(f"Derived columns added to {table_name}")

# COMMAND ----------

floor(months_between(current_date(), col("DOB")) / 12)
datediff(current_date(), col("Flight_Dt")) > 90

# Testing GitHub commit