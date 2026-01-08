import sys
import json
import boto3
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.sql.functions import col, lit, current_date

# =========================================================
# STEP 1: Initialize Glue Job
# =========================================================

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# =========================================================
# STEP 2: Read Snowflake Credentials from AWS Secrets Manager
# =========================================================

secret_name = "arn:aws:secretsmanager:us-east-1:920822857299:secret:snowflake-CD80sM"
region_name = "us-east-1"

client = boto3.client("secretsmanager", region_name=region_name)
secret_value = client.get_secret_value(SecretId=secret_name)
secret = json.loads(secret_value["SecretString"])

# =========================================================
# STEP 3: Define Snowflake Connection Options
# =========================================================

sf_options = {
    "sfURL": "https://KYNPEVH-VW16779.snowflakecomputing.com",
    "sfUser": secret["sfUser"],
    "sfPassword": secret["sfPassword"],
    "sfDatabase": "RETAIL_DB",
    "sfSchema": "AUDIT",
    "sfWarehouse": "COMPUTE_WH",
    "sfRole": "SYSADMIN"
}

# =========================================================
# STEP 4: Read New Customer Data from S3
# =========================================================

new_df = spark.read \
    .option("header", "true") \
    .csv("s3://bks-scd-bucket/customers/")

# =========================================================
# STEP 5: Read Current Records from Snowflake
# =========================================================

current_df = spark.read \
    .format("snowflake") \
    .options(**sf_options) \
    .option("dbtable", "RETAIL_DB.AUDIT.CUSTOMER_DIM") \
    .load() \
    .filter(col("is_current") == True)

# =========================================================
# STEP 6: Initial Load (Day-1)
# =========================================================

if current_df.count() == 0:
    initial_df = new_df.select(
        col("customer_id"),
        col("customer_name"),
        col("address"),
        col("phone"),
        current_date().alias("effective_from"),
        lit("9999-12-31").alias("effective_to"),
        lit(True).alias("is_current")
    )

    initial_df.write \
        .format("snowflake") \
        .options(**sf_options) \
        .option("dbtable", "RETAIL_DB.AUDIT.CUSTOMER_DIM") \
        .mode("append") \
        .save()

    print("Initial load completed")

# =========================================================
# STEP 7: SCD-Type-2 Processing (Day-N)
# =========================================================
else:
    join_df = new_df.alias("new").join(
        current_df.alias("old"),
        "customer_id",
        "left"
    )

    # -------------------------------
    # STEP 7a: Changed Records
    # -------------------------------

    changed_df = join_df.filter(
        col("old.customer_id").isNotNull() &
        (
            (col("new.address") != col("old.address")) |
            (col("new.phone") != col("old.phone"))
        )
    )

    # -------------------------------
    # STEP 8: Expire Old Records
    # -------------------------------

    expired_df = changed_df.select(
        col("old.customer_id"),
        col("old.customer_name"),
        col("old.address"),
        col("old.phone"),
        col("old.effective_from"),
        current_date().alias("effective_to"),
        lit(False).alias("is_current")
    )

    # -------------------------------
    # STEP 9: Insert Updated Records
    # -------------------------------

    updated_df = changed_df.select(
        col("new.customer_id"),
        col("new.customer_name"),
        col("new.address"),
        col("new.phone"),
        current_date().alias("effective_from"),
        lit("9999-12-31").alias("effective_to"),
        lit(True).alias("is_current")
    )

    # -------------------------------
    # STEP 10: New Customers
    # -------------------------------

    new_customers_df = join_df.filter(
        col("old.customer_id").isNull()
    ).select(
        col("new.customer_id"),
        col("new.customer_name"),
        col("new.address"),
        col("new.phone"),
        current_date().alias("effective_from"),
        lit("9999-12-31").alias("effective_to"),
        lit(True).alias("is_current")
    )

    # -------------------------------
    # STEP 11: Write to Snowflake
    # -------------------------------

    expired_df.write \
        .format("snowflake") \
        .options(**sf_options) \
        .option("dbtable", "RETAIL_DB.AUDIT.CUSTOMER_DIM") \
        .mode("append") \
        .save()

    updated_df.write \
        .format("snowflake") \
        .options(**sf_options) \
        .option("dbtable", "RETAIL_DB.AUDIT.CUSTOMER_DIM") \
        .mode("append") \
        .save()

    new_customers_df.write \
        .format("snowflake") \
        .options(**sf_options) \
        .option("dbtable", "RETAIL_DB.AUDIT.CUSTOMER_DIM") \
        .mode("append") \
        .save()

    print("SCD-Type-2 processing completed")

# =========================================================
# STEP 12: Commit Glue Job
# =========================================================

job.commit()
print("Glue job finished successfully")
