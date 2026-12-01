from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("MissingDates") \
    .master("local[*]") \
    .getOrCreate()

data = [
    (101, "2026-01-01"),
    (101, "2026-01-03"),
    (101, "2026-01-06"),
    (102, "2026-01-02"),
    (102, "2026-01-04"),
    (102, "2026-01-05")
]

df = spark.createDataFrame(
    data,
    ["customer_id", "transaction_date"]
)

df = df.withColumn(
    "transaction_date",
    F.to_date("transaction_date")
)
df1=df.groupBy("customer_id").agg(F.min("transaction_date").alias("start_date"),
                                                              F.max("transaction_date").alias("end_date"))

date_range=df1.withColumn("all_dates",
                          F.sequence(
                              F.col("start_date"),
                              F.col("end_date"),
                              F.expr("INTERVAL 1 DAY")
                          ))

all_dates_df=date_range.select("customer_id",
                               F.explode("all_dates").alias("missing_date"))

result_df=all_dates_df.join(df,(all_dates_df.customer_id==df.customer_id)& (all_dates_df.missing_date==df.transaction_date),"left_anti")

final_df=result_df.select("customer_id",
                          "missing_date"
                          ).orderBy("customer_id",
                          "missing_date"
                         )
final_df.show()