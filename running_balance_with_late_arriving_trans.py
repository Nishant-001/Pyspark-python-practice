from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("RunningBalance") \
    .master("local[*]") \
    .getOrCreate()

data = [
    (101, 1, "2026-01-01 10:00:00", "CREDIT", 1000),
    (101, 2, "2026-01-01 11:00:00", "DEBIT", 200),
    (101, 3, "2026-01-01 11:00:00", "CREDIT", 500),
    (101, 4, "2026-01-01 12:00:00", "DEBIT", 100),
    (102, 5, "2026-01-01 10:00:00", "CREDIT", 2000),
    (102, 6, "2026-01-01 11:00:00", "DEBIT", 500),
    (102, 6, "2026-01-01 11:00:00", "DEBIT", 500)
]

df = spark.createDataFrame(
    data,
    ["account_id", "transaction_id", "transaction_time", "type", "amount"]
)

df = df.withColumn(
    "transaction_time",
    F.to_timestamp("transaction_time")
)
df1=df.drop_duplicates(["transaction_id"])
window_spec=Window.partitionBy("account_id").orderBy("transaction_time","transaction_id").rowsBetween(Window.unboundedPreceding,Window.currentRow)
df2=df1.withColumn("running_total",F.sum(F.when(
    F.col("type")=="CREDIT",F.col("amount")
    ).otherwise(-1*F.col("amount"))).over(window_spec))
df2.show()