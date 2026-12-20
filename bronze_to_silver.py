
import sys
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

# Initialize Glue
args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "BRONZE_PATH", "SILVER_PATH"]
)

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

BRONZE_PATH = args["BRONZE_PATH"]
SILVER_PATH = args["SILVER_PATH"]

# 1. Read raw customer JSON
df = (
    spark.read
    .option("multiline", "true")
    .json(BRONZE_PATH)
)

# 2. Remove duplicate records
df = df.dropDuplicates()

# 3. Remove rows containing NULL in any column
df = df.dropna(how="any")

# 4. Rename and transform columns
df = df.withColumnRenamed("ID", "customer_id")

df = df.withColumn(
    "name",
    F.concat_ws(
        " ",
        F.col("First name"),
        F.col("Last name")
    )
)

df = (
    df
    .withColumnRenamed("contact number", "phone_number")
    .withColumnRenamed("Email", "email")
    .withColumnRenamed("Country", "country")
    .withColumnRenamed("tier", "tier")
    .withColumnRenamed("Payment", "payment_method")
    .withColumnRenamed("Account status", "account_status")
    .withColumnRenamed("verified", "verified")
)

# 5. Select final Silver columns
silver_df = df.select(
    "customer_id",
    "name",
    "email",
    "phone_number",
    "country",
    "tier",
    "payment_method",
    "account_status",
    "verified"
)

# 6. Write cleaned data to Silver S3
silver_df.write \
    .mode("overwrite") \
    .format("parquet") \
    .save(SILVER_PATH)

job.commit()
