from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

spark = SparkSession.builder \
    .appName("PySpark UDF Example") \
    .master("local[*]") \
    .getOrCreate()

# Sample data
data = [
    (1, "Amit", 30000),
    (2, "Neha", 60000),
    (3, "Rahul", 90000),
    (4, "Priya", 45000)
]

df = spark.createDataFrame(
    data,
    ["id", "name", "salary"]
)

# Define Python function
@udf(returnType=StringType())
def categorize_salary(salary):
    if salary < 40000:
        return "Low"
    elif salary < 70000:
        return "Medium"
    else:
        return "High"

# Register function as a UDF
# salary_udf = udf(categorize_salary, StringType())

# Apply UDF
result_df = df.withColumn(
    "salary_category",
    categorize_salary(df["salary"])
)

result_df.show()

spark.stop()