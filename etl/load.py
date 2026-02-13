from pyspark.sql import SparkSession
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv
import os
load_dotenv()
DB_PASSWORD = os.getenv("DB_PASSWORD")
spark = SparkSession.builder.appName("LoadToPostgres").getOrCreate()

try:
    engine = create_engine(
        "postgresql://postgres:{DB_PASSWORD}@localhost:5432/sales_data_analytics"
    )
    print("Connected Successfully.")
except Exception as e:
    print(e)

def load_table(parquet_path, table_name):
    df = spark.read.parquet(parquet_path)
    pdf = df.toPandas()
    pdf.to_sql(
        table_name,
        engine,
        if_exists = "replace",
        index = False
    )
    print(f"Loaded {table_name}")

load_table("data/processed/dim_customers", "dim_customer")
load_table("data/processed/dim_branch", "dim_branch")
load_table("data/processed/dim_category", "dim_category")
load_table("data/processed/dim_product", "dim_product")