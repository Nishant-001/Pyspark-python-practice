from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("SCD2") \
    .master("local[*]") \
    .getOrCreate()

existing_data = [
    (101, "Nishant", "Delhi", "2025-01-01", "9999-12-31", True),
    (102, "Rahul", "Mumbai", "2025-01-01", "9999-12-31", True),
    (103, "Amit", "Pune", "2025-01-01", "9999-12-31", True)
]

incoming_data = [
    (101, "Nishant", "Gurgaon"),
    (102, "Rahul", "Mumbai"),
    (103, "Amit", "Bangalore"),
    (104, "Rohit", "Delhi")
]

old_df = spark.createDataFrame(
    existing_data,
    [
        "customer_id", "name", "city",
        "effective_start_date", "effective_end_date", "is_current"
    ]
)

new_df = spark.createDataFrame(
    incoming_data,
    ["customer_id", "name", "city"]
)
process_date = "2026-11-30"
end_date = "9999-12-30"
# joined_df=old_df.alias("new").join(new_df.alias("old"),on="customer_id",how="inner")
changed_df=new_df.join(old_df,on="customer_id",how="left").filter((new_df.city!=old_df.city) | (new_df.name!=old_df.name)).select(
    new_df.customer_id,new_df.name,new_df.city)

new_customers_df=new_df.join(old_df,on="customer_id",how="left_anti")
expired_df = (
    old_df.alias("old")
    .join(
        changed_df.select("customer_id").alias("changed"),
        on="customer_id",
        how="inner"
    )
    .withColumn(
        "effective_end_date",
        F.date_sub(F.to_date(F.lit(process_date)), 1)
    )
    .withColumn(
        "effective_end_date",
        F.col("effective_end_date").cast("string")
    )
    .withColumn("is_current", F.lit(False))
)
addition_df=changed_df.unionByName(new_customers_df)

insert_Df=addition_df.withColumn("effective_start_date",F.lit("2026-12-30")).withColumn("effective_end_date",F.lit("9999-12-31")).withColumn("is_current",F.lit(True))
unchanged_df = (
    old_df.alias("old")
    .join(
        changed_df.select("customer_id").alias("changed"),
        on="customer_id",
        how="left_anti"
    ))
expired_df.show()

final_df=unchanged_df.unionByName(insert_Df).unionByName(expired_df)
final_df.show()

# insert_Df.show()