from delta.tables import DeltaTable
from pyspark.sql import functions as F

target_table = "dim_customer"

# Add hash to source
source_df = source_df.withColumn(
    "hash_value",
    F.sha2(
        F.to_json(
            F.struct("name", "city")
        ),
        256
    )
)

# Add effective dates and current flag
source_df = (
    source_df
    .withColumn("effective_start_date", F.current_timestamp())
    .withColumn(
        "effective_end_date",
        F.to_timestamp(F.lit("9999-12-31 23:59:59"))
    )
    .withColumn("is_current", F.lit(True))
)

delta_table = DeltaTable.forName(spark, target_table)

# Get only the current target records
current_target = (
    delta_table.toDF()
    .filter(F.col("is_current") == True)
    .select(
        "customer_id",
        F.col("hash_value").alias("target_hash")
    )
)

# Identify changed and new records
comparison_df = source_df.alias("s").join(
    current_target.alias("t"),
    on="customer_id",
    how="left"
)

# Changed records need an expiration row and a new insertion row.
changed_records = comparison_df.filter(
    F.col("target_hash").isNotNull() &
    (F.col("hash_value") != F.col("target_hash"))
)

# New records have no current target match.
new_records = comparison_df.filter(
    F.col("target_hash").isNull()
)

# Row to expire the existing version
expire_rows = changed_records.select(
    F.col("customer_id").alias("merge_key"),
    "customer_id",
    "name",
    "city",
    "hash_value",
    "effective_start_date",
    "effective_end_date",
    "is_current",
    F.lit("EXPIRE").alias("action")
)

# Row to insert the new version
insert_rows = (
    changed_records.unionByName(new_records)
    .select(
        F.lit(None).cast("long").alias("merge_key"),
        "customer_id",
        "name",
        "city",
        "hash_value",
        "effective_start_date",
        "effective_end_date",
        "is_current",
        F.lit("INSERT").alias("action")
    )
)

staging_df = expire_rows.unionByName(insert_rows)

# Execute MERGE
delta_table.alias("t").merge(
    staging_df.alias("s"),
    """
    t.customer_id = s.merge_key
    AND t.is_current = true
    """
).whenMatchedUpdate(
    condition="s.action = 'EXPIRE'",
    set={
        "is_current": "false",
        "effective_end_date": "s.effective_start_date"
    }
).whenNotMatchedInsert(
    condition="s.action = 'INSERT'",
    values={
        "customer_id": "s.customer_id",
        "name": "s.name",
        "city": "s.city",
        "hash_value": "s.hash_value",
        "effective_start_date": "s.effective_start_date",
        "effective_end_date": "s.effective_end_date",
        "is_current": "s.is_current"
    }
).execute()