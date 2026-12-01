from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("NestedJSON") \
    .master("local[*]") \
    .getOrCreate()

data = [
    ('''
    {
        "customer_id": 101,
        "customer_name": "Nishant",
        "orders": [
            {
                "order_id": "O1",
                "items": [
                    {"product": "Laptop", "quantity": 1, "price": 60000},
                    {"product": "Mouse", "quantity": 2, "price": 500}
                ]
            },
            {
                "order_id": "O2",
                "items": [
                    {"product": "Mobile", "quantity": 1, "price": 20000}
                ]
            }
        ]
    }
    ''',)
]

df = spark.createDataFrame(data, ["json_data"])
schema=StructType([
    StructField("customer_id",IntegerType(),True),
    StructField("customer_name",StringType(),True),

    StructField("orders",ArrayType(
        StructType([StructField("order_id",StringType(),True),
                StructField("items",ArrayType(
                    StructType([StructField("product",StringType(),True),
                                StructField("quantity",IntegerType(),True),
                                StructField("price",IntegerType(),True)])
                    ),True)
])
        ),True)
])
df = df.withColumn(
    "parsed",
    F.from_json(
        "json_data",
        schema
    )
).drop(F.col("json_data"))
df1=df.select(
    "parsed.customer_id",
    "parsed.customer_name",
    F.explode("parsed.orders").alias("orders")
)
df2=df1.select(
    "customer_id",
    "customer_name",
    "orders.order_id",
    F.explode("orders.items").alias("items")
)
df3=df2.select(
    F.col("customer_id"),
    F.col("customer_name"),
    F.col("order_id"),
    F.col("items.product").alias("product"),
    F.col("items.quantity").alias("quanitity"),
    F.col("items.price").alias("price")
)
df3.show(truncate=False)