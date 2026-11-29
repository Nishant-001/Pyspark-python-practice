# +--------------+---------+
# | Column Name  | Type    |
# +--------------+---------+
# | player_id    | int     |
# | device_id    | int     |
# | event_date   | date    |
# | games_played | int     |
# +--------------+---------+
# (player_id, event_date) is the primary key (combination of columns with unique values) of this table.
# This table shows the activity of players of some games.
# Each row is a record of a player who logged in and played a number of games (possibly 0) before logging out on someday using some device.

# Write a solution to report the fraction of players that logged in again on the day after the day they first logged in, rounded to 2 decimal places. In other words, you need to determine the number of players who logged in on the day immediately following their initial login, and divide it by the number of total players.

# The result format is in the following example.

 

# Example 1:

# Input: 
# Activity table:
# +-----------+-----------+------------+--------------+
# | player_id | device_id | event_date | games_played |
# +-----------+-----------+------------+--------------+
# | 1         | 2         | 2016-03-01 | 5            |
# | 1         | 2         | 2016-03-02 | 6            |
# | 2         | 3         | 2017-06-25 | 1            |
# | 3         | 1         | 2016-03-02 | 0            |
# | 3         | 4         | 2018-07-03 | 5            |
# +-----------+-----------+------------+--------------+
# Output: 
# +-----------+
# | fraction  |
# +-----------+
# | 0.33      |
# +-----------+
# Explanation: 
# Only the player with id 1 logged back in after the first day he had logged in so the answer is 1/3 = 0.33
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, DateType
)
from pyspark.sql.functions import col,lag,when,datediff,count_distinct,sum,try_divide
from pyspark.sql.window import Window
from datetime import date

spark = SparkSession.builder \
    .appName("PlayerActivity") \
    .getOrCreate()

# Define schema
schema = StructType([
    StructField("player_id", IntegerType(), True),
    StructField("device_id", IntegerType(), True),
    StructField("event_date", DateType(), True),
    StructField("games_played", IntegerType(), True)
])

# Define data
data = [
    (1, 2, date(2016, 3, 1), 5),
    (1, 2, date(2016, 3, 2), 6),
    (2, 3, date(2017, 6, 25), 1),
    (3, 1, date(2016, 3, 2), 0),
    (3, 4, date(2018, 7, 3), 5)
]

# Create DataFrame
df = spark.createDataFrame(data, schema)
window_spec=Window.partitionBy("player_id").orderBy("event_date")
df1=df.withColumn("flag",when(datediff(col("event_date"),lag(col("event_date")).over(window_spec))==1,1).otherwise(0))
df2=df1.agg(
           try_divide(sum(col("flag")).alias("foll_day_login_count")/(count_distinct(col("player_id")).alias("total_players"))).alias("fraction")
)

df2.show()
# df.printSchema()