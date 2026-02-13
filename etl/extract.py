from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Sales Data").getOrCreate()

branches = spark.read.csv("data/raw/Branches.csv",header=True,inferSchema=True)
categories = spark.read.csv("data/raw/Categories.csv",header=True,inferSchema=True)
customers = spark.read.csv("data/raw/Customers.csv",header=True,inferSchema=True)
order_details = spark.read.csv("data/raw/Order_Details.csv",header=True,inferSchema=True)
orders = spark.read.csv("data/raw/Orders.csv",header=True,inferSchema=True)

print("Customers:", customers.count())
print("Orders:", orders.count())
print("Order Details:", order_details.count())
print("Branches:", branches.count())
print("Categories:", categories.count())