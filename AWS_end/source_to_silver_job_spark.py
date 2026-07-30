import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

RAW_PATH = "s3://adhiyanaoregonbucket/raw/"
PROCESSED_PATH = "s3://adhiyanaoregonbucket/processed/"

# ---------- ORDERS ----------
orders = spark.read.option("header", True).csv(RAW_PATH + "orders.csv")

orders = orders.withColumn("quantity", orders["quantity"].cast("int")) \
               .withColumn("order_date", orders["order_date"].cast("date"))

# Dedup: partition by business key, order by order_date desc (same logic as your SQL answer)
dedup_window = Window.partitionBy("order_id").orderBy(F.col("order_date").desc())
orders = orders.withColumn("rn", F.row_number().over(dedup_window)) \
               .filter(F.col("rn") == 1) \
               .drop("rn")

# Data quality: flag negative quantities instead of silently dropping
orders_clean = orders.filter(F.col("quantity") > 0)
orders_rejected = orders.filter(F.col("quantity") <= 0)

# Write clean + rejected separately (rejected = your "quarantine table" concept)
orders_clean.write.mode("overwrite").partitionBy("order_date").parquet(PROCESSED_PATH + "orders_clean/")
orders_rejected.write.mode("overwrite").parquet(PROCESSED_PATH + "orders_rejected/")

# ---------- CUSTOMERS ----------
customers = spark.read.option("header", True).csv(RAW_PATH + "customers.csv")
cust_window = Window.partitionBy("customer_id").orderBy(F.col("signup_date").desc())
customers_clean = customers.withColumn("rn", F.row_number().over(cust_window)) \
                            .filter(F.col("rn") == 1).drop("rn") \
                            .withColumn("region", F.trim(F.initcap("region")))  # standardize casing

customers_clean.write.mode("overwrite").parquet(PROCESSED_PATH + "customers_clean/")

# ---------- PRODUCTS ----------
products = spark.read.option("header", True).csv(RAW_PATH + "products.csv")
products = products.withColumn("unit_price", products["unit_price"].cast("double"))
prod_window = Window.partitionBy("product_id").orderBy(F.col("unit_price").desc())
products_clean = products.withColumn("rn", F.row_number().over(prod_window)) \
                          .filter((F.col("rn") == 1) & (F.col("unit_price") > 0)) \
                          .drop("rn")

products_clean.write.mode("overwrite").parquet(PROCESSED_PATH + "products_clean/")

job.commit()