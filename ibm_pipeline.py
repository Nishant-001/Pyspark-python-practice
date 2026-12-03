
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql import DataFrame


class PySparkJob:

    def __init__(self):
        self.spark = self.get_spark_session()

    def get_spark_session(self):
        from pyspark.sql import SparkSession

        return (
            SparkSession.builder
            .appName("Comment Classification")
            .getOrCreate()
        )

    # --------------------------------------------------
    # 1. CLEAN AND DEDUPLICATE
    # --------------------------------------------------

    def clean_and_deduplicate(self, raw_df: DataFrame) -> DataFrame:

        cleaned_df = (
            raw_df

            # Remove leading/trailing spaces from comment text
            .withColumn(
                "comment_text",
                F.trim(F.col("comment_text"))
            )

            # Remove null or empty comments
            .filter(
                F.col("comment_text").isNotNull() &
                (F.col("comment_text") != "")
            )

            # Replace null user_id
            .fillna({"user_id": "anonymous"})

            # Replace null platform
            .fillna({"platform": "unknown"})

            # Parse posted_at and extract date
            .withColumn(
                "post_date",
                F.to_date(
                    F.to_timestamp(
                        F.col("posted_at"),
                        "yyyy-MM-dd HH:mm:ss"
                    )
                )
            )

            # Remove duplicate comment IDs
            .dropDuplicates(["comment_id"])
        )

        return cleaned_df

    # --------------------------------------------------
    # 2. ASSIGN CATEGORIES
    # --------------------------------------------------

    def assign_categories(
        self,
        cleaned_df: DataFrame,
        keywords_df: DataFrame
    ) -> DataFrame:

        # Convert comma-separated keywords into individual rows
        exploded_keywords = (
            keywords_df
            .withColumn(
                "keyword",
                F.explode(F.split(F.col("keywords"), ","))
            )
            .withColumn(
                "keyword",
                F.trim(F.col("keyword"))
            )
            .filter(F.col("keyword") != "")
        )

        # Match comment text against individual keywords
        matched_df = (
            cleaned_df.alias("c")
            .crossJoin(
                F.broadcast(exploded_keywords).alias("k")
            )
            .filter(
                F.instr(
                    F.lower(F.col("c.comment_text")),
                    F.lower(F.col("k.keyword"))
                ) > 0
            )
            .select(
                "c.*",
                F.col("k.category").alias("category")
            )
            .dropDuplicates(["comment_id", "category"])
        )

        # Identify comments that did not match any category
        unmatched_df = (
            cleaned_df
            .join(
                matched_df.select("comment_id").distinct(),
                on="comment_id",
                how="left_anti"
            )
            .withColumn(
                "category",
                F.lit("uncategorized")
            )
        )

        # Combine matched and unmatched comments
        categorized_df = matched_df.unionByName(unmatched_df)

        # Final deduplication
        return categorized_df.dropDuplicates(
            ["comment_id", "category"]
        )

    # --------------------------------------------------
    # 3. COMPUTE DAILY METRICS
    # --------------------------------------------------

    def compute_daily_metrics(
        self,
        categorized_df: DataFrame
    ) -> DataFrame:

        # Daily aggregation by date and category
        daily_df = (
            categorized_df
            .groupBy("post_date", "category")
            .agg(
                F.count("*").alias("comment_count"),

                F.countDistinct("user_id").alias("unique_users"),

                F.round(
                    F.avg(
                        F.length(F.col("comment_text"))
                    ),
                    2
                ).alias("avg_comment_length")
            )
        )

        # Running total within each category
        window_spec = (
            Window
            .partitionBy("category")
            .orderBy("post_date")
            .rowsBetween(
                Window.unboundedPreceding,
                Window.currentRow
            )
        )

        metrics_df = (
            daily_df
            .withColumn(
                "running_total",
                F.sum("comment_count").over(window_spec)
            )
            .select(
                "post_date",
                "category",
                "comment_count",
                "unique_users",
                "avg_comment_length",
                "running_total"
            )
            .orderBy(
                F.col("post_date").asc(),
                F.col("category").asc()
            )
        )

        return metrics_df

    # --------------------------------------------------
    # 4. WRITE PARTITIONED OUTPUT
    # --------------------------------------------------

    def write_partitioned_output(
        self,
        metrics_df: DataFrame,
        output_path: str
    ) -> None:

        (
            metrics_df
            .coalesce(1)
            .write
            .format("parquet")
            .mode("overwrite")
            .partitionBy("post_date")
            .save(output_path)
        )
