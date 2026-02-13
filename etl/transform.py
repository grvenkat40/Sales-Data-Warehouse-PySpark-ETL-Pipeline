from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, current_date, when, regexp_replace
from pyspark.sql.types import DoubleType

spark = SparkSession.builder.appName("Transformer").getOrCreate()

def Branchers_data():
    branches = spark.read.csv(
        "data/raw/Branches.csv",
        header = True,
        inferSchema = True
    )

    branches = branches.toDF(*[c.lower() for c in branches.columns])
    branches = branches.withColumn('lat', col("lat")/100000000) \
                        .withColumn("lon", col("lon")/100000000)

    branches.show(4)
    # branches.write.mode("overwrite").parquet("data/processed/dim_branch")

def Customers_data():
    customers = spark.read.csv(
        "data/raw/Customers.csv",
        header = True,
        inferSchema = True,
        sep = ";"
    )

    customers = customers.toDF(*[c.lower() for c in customers.columns])

    customers = customers.withColumn("usergender",
                when(col("usergender") == "K", "Female")
                .when(col("usergender") == "E", "Male")
                .otherwise("Other")
    )
    customers = customers.withColumn(
        "age",
        year(current_date()) - year(col("userbirthdate"))   
    )

    dim_customer = customers.select(
        col("userid").alias("customer_id"),
        col("status_").alias("customer_status"),
        col("usergender").alias("gender"),
        col("age"),
        col("region"),
        col("city"),
        col("town")
    )
    dim_customer = dim_customer.dropDuplicates(["customer_id"])

    dim_customer.printSchema()
    # customers.select("usergender").distinct().show(10)
    dim_customer.show(10)
    # dim_customer.write.mode("overwrite").parquet("data/processed/dim_customers")

def Categories_data():
    categories = spark.read.csv(
        "data/raw/Categories.csv",
        header=True,
        inferSchema=True
    )
    categories = categories.toDF(*[c.lower() for c in categories.columns])

    dim_category = categories.select(
        "category1_id", "category1",
        "category2_id", "category2",
        "category3_id", "category3",
        "category4_id", "category4"
    ).dropDuplicates()

    dim_category.printSchema()
    dim_category.show(8, truncate=False)

    # dim_category.write.mode("overwrite").parquet("data/processed/dim_category")

def product_data():
    categories = spark.read.csv(
        "data/raw/Categories.csv",
        header=True,
        inferSchema=True
    )
    categories = categories.toDF(*[c.lower() for c in categories.columns])

    dim_product = categories.select(
        col("itemid").alias("product_id"),
        col("itemcode"),
        col("itemname"),
        col("brand"),
        col("category4_id").alias("category_id")
    ).dropDuplicates(["product_id"])

    dim_product.printSchema()
    dim_product.show(8, truncate=False)

    # dim_product.write.mode("overwrite").parquet("data/processed/dim_product")

def orders_data():
    orders = spark.read.csv(
        "data/raw/Orders.csv",
        header = True,
        inferSchema = True,
    )
    orders = orders.toDF(*[c.lower() for c in orders.columns])
    dim_orders = orders.select(
        col("orderid"),
        col("userid").alias("customer_id"),
        col("branch_id"),
        col("date_").alias("order_date")
    )
    dim_orders = dim_orders.filter(
        col("order_date") >= "2022-01-01"
    ).filter(
        col("order_date") < "2022-02-01"
    )
    return dim_orders
    # dim_orders.printSchema()
    # print(dim_orders.count())
    # dim_orders.write.mode("overwrite").parquet("data/processed/dim_orders")

def orders_Details_data():
    order_detail = spark.read.csv(
        "data/raw/Order_Details.csv",
        header = True,
        inferSchema = True,
    )
    order_detail = order_detail.toDF(*[c.lower() for c in order_detail.columns])
    order_detail = order_detail.withColumn(
        "unitprice", regexp_replace("unitprice", ",", ".").cast(DoubleType()))
    order_detail = order_detail.withColumn(
        "totalprice", regexp_replace("totalprice", ",", ".").cast(DoubleType()))

    return order_detail
    # order_detail.printSchema()
    # order_detail.show(5)
    # order_detail.write.mode("overwrite").parquet("data/processed/order_detail")

def fact_sales_data():
    orders = orders_data()
    order_details = orders_Details_data()

    fact_sales = order_details.join(
        orders,
        on = "orderid",
        how = "inner"
    ).select(
        col("orderid").alias("order_id"),
        col("orderdetailid").alias("order_detail_id"),
        col("order_date"),
        col("customer_id"),
        col("branch_id"),
        col("itemid").alias("product_id"),
        col("amount").alias("quantity"),
        col("unitprice").alias("unit_price"),
        col("totalprice").alias("total_price")
    )
    fact_sales.limit(1).write.mode("overwrite").partitionBy("order_date").parquet("data/processed/fact_sales")
    # fact_sales.sample(fraction=0.03).write.mode("overwrite").partitionBy("order_date").parquet("data/processed/fact_sales")


if __name__ == "__main__":
    # Branchers_data()
    # Customers_data()
    # Categories_data()
    product_data()
    # orders_data()
    # fact_sales_data()
    print("Done")