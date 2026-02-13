from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_replace, col
from pyspark.sql.types import DoubleType
spark = SparkSession.builder.appName("Analytics").getOrCreate()

spark.read.parquet("data/processed/dim_customers").createOrReplaceTempView("dim_customers")
spark.read.parquet("data/processed/dim_branch").createOrReplaceTempView("dim_branch")
spark.read.parquet("data/processed/dim_category").createOrReplaceTempView("dim_category")
spark.read.parquet("data/processed/dim_orders").createOrReplaceTempView("dim_orders")
spark.read.parquet("data/processed/dim_product").createOrReplaceTempView("dim_product")

# ---------------------------
# Load RAW TRANSACTIONS
# ---------------------------

orders = spark.read.csv(
    "data/raw/Orders.csv",
    header=True,
    inferSchema=True
).toDF(*[c.lower() for c in spark.read.csv(
    "data/raw/Orders.csv",
    header=True,
    inferSchema=True
).columns])

orders.createOrReplaceTempView("orders")

order_details = spark.read.csv(
    "data/raw/Order_Details.csv",
    header=True,
    inferSchema=True
).toDF(*[c.lower() for c in spark.read.csv(
    "data/raw/Order_Details.csv",
    header=True,
    inferSchema=True
).columns])

order_details = order_details \
    .withColumn("unitprice",
        regexp_replace("unitprice", ",", ".").cast(DoubleType())) \
    .withColumn("totalprice",
        regexp_replace("totalprice", ",", ".").cast(DoubleType()))

order_details.createOrReplaceTempView("order_details")

# -------------------------------
# SQL ANALYTICS
# -------------------------------

query = """
SELECT b.region, sum(od.totalprice) as revenue
from order_details od
JOIN 
orders o
on o.orderid = od.orderid
JOIN
dim_branch b
on o.branch_id = b.branch_id
GROUP BY b.region
ORDER BY revenue DESC
limit 10
"""
result = spark.sql(query)
result.show(10)


