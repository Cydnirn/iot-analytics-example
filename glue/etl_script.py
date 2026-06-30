"""
AWS Glue ETL Job – Clean & Transform Exported IoT CSV Data

Reads raw CSV files exported from DynamoDB (stored in S3), performs basic
cleaning and type conversion, then writes the cleaned result directly into
a Glue Data Catalog table (backed by an S3 location managed by Glue).

The table is immediately queryable via Amazon Athena — no separate CREATE
TABLE step is needed.

Prewritten for the Glue Spark runtime (Python 3).

Job parameters (passed via Glue job arguments):
    --INPUT_PATH    : S3 path to raw CSV files
    --DATA_BUCKET   : S3 bucket where Glue stores the catalog table's Parquet
    --DATABASE_NAME : Glue Data Catalog database name
    --TABLE_NAME    : Glue Data Catalog table name
"""

import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Parse job arguments
# ---------------------------------------------------------------------------
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "INPUT_PATH",
        "DATA_BUCKET",
        "DATABASE_NAME",
        "TABLE_NAME",
    ],
)

# ---------------------------------------------------------------------------
# Initialise contexts
# ---------------------------------------------------------------------------
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# ---------------------------------------------------------------------------
# 1. Read raw CSV
# ---------------------------------------------------------------------------
df = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "false")  # read everything as string first
    .load(args["INPUT_PATH"])
)

# ---------------------------------------------------------------------------
# 2. Clean & transform
# ---------------------------------------------------------------------------

# Drop rows where critical columns are null
df_clean = df.filter(
    df["device_id"].isNotNull()
    & df["timestamp"].isNotNull()
    & df["temperature"].isNotNull()
    & df["humidity"].isNotNull()
)

# Convert numeric columns
df_clean = df_clean.withColumn("temperature", df_clean["temperature"].cast("float"))
df_clean = df_clean.withColumn("humidity", df_clean["humidity"].cast("float"))

# Remove obvious outliers (optional — adjust bounds as needed)
df_clean = df_clean.filter((F.col("temperature") >= -50) & (F.col("temperature") <= 60))
df_clean = df_clean.filter((F.col("humidity") >= 0) & (F.col("humidity") <= 100))

# Drop duplicate rows (same device_id + timestamp)
df_clean = df_clean.dropDuplicates(["device_id", "timestamp"])

row_count = df_clean.count()

# ---------------------------------------------------------------------------
# 3. Write directly to Glue Data Catalog table
# ---------------------------------------------------------------------------
db_name = args["DATABASE_NAME"]
tbl_name = args["TABLE_NAME"]
s3_path = f"s3://{args['DATA_BUCKET']}/glue/{db_name}/{tbl_name}/"

# Convert Spark DataFrame → Glue DynamicFrame
cleaned_dyf = DynamicFrame.fromDF(df_clean, glueContext, "cleaned")

# Write data + register/update the catalog table in one operation
sink = glueContext.getSink(
    connection_type="s3",
    path=s3_path,
    enableUpdateCatalog=True,
    updateBehavior="UPDATE_IN_DATABASE",
)
sink.setFormat("glueparquet")
sink.setCatalogInfo(
    catalogDatabase=db_name,
    catalogTableName=tbl_name,
)
sink.writeFrame(cleaned_dyf)

print(
    f"Written {row_count} clean rows to Glue catalog "
    f"`{db_name}`.`{tbl_name}` → queryable via Athena"
)

# ---------------------------------------------------------------------------
# Commit job
# ---------------------------------------------------------------------------
job.commit()
