from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, initcap, when, expr, from_utc_timestamp, month, year, lit, row_number, desc
)
from pyspark.sql.types import BooleanType
from pyspark.sql.window import Window

# ---------------------------------------------------------
# 1. Initialize Spark session
# ---------------------------------------------------------
spark = SparkSession.builder \
    .appName("Springer_Capital_Referral_Pipeline") \
    .getOrCreate()

# ---------------------------------------------------------
# 2. Load data
# ---------------------------------------------------------
# Assuming the CSV files are in a folder named 'data' inside your Docker container
user_referrals = spark.read.csv("data/user_referrals.csv", header=True, inferSchema=True)
lead_logs = spark.read.csv("data/lead_log.csv", header=True, inferSchema=True)
paid_transactions = spark.read.csv("data/paid_transactions.csv", header=True, inferSchema=True)
referral_rewards = spark.read.csv("data/referral_rewards.csv", header=True, inferSchema=True)
user_logs = spark.read.csv("data/user_logs.csv", header=True, inferSchema=True)
user_referral_logs = spark.read.csv("data/user_referral_logs.csv", header=True, inferSchema=True)
user_referral_statuses = spark.read.csv("data/user_referral_statuses.csv", header=True, inferSchema=True)

# ---------------------------------------------------------
# 3. Data cleaning
# ---------------------------------------------------------
# Drop any rows with entirely null essential keys (per requirements: "Null value should not exist/removed")
user_referrals = user_referrals.na.drop(subset=["referral_id", "referrer_id"])

# ---------------------------------------------------------
# 4. Data processing & Feature Engineering
# ---------------------------------------------------------

# Apply Initcap to all string columns in user_logs EXCEPT 'homeclub'
for column in [f.name for f in user_logs.schema.fields if f.dataType.typeName() == 'string']:
    if column not in ['homeclub', 'timezone_homeclub']:
        user_logs = user_logs.withColumn(column, initcap(col(column)))

# NEW: Filter the logs table to only keep the MOST RECENT log for each referral to prevent row duplication
window_spec = Window.partitionBy("user_referral_id").orderBy(desc("created_at"))
latest_referral_logs = user_referral_logs.withColumn("rn", row_number().over(window_spec)) \
    .filter(col("rn") == 1).drop("rn")

# Table Joins: Use the new 'latest_referral_logs' to ensure exactly 1 row per referral
joined_df = user_referrals.alias("ur") \
    .join(user_logs.alias("ul"), col("ur.referrer_id") == col("ul.user_id"), "left") \
    .join(latest_referral_logs.alias("url"), col("ur.referral_id") == col("url.user_referral_id"), "left") \
    .join(paid_transactions.alias("pt"), col("ur.transaction_id") == col("pt.transaction_id"), "left") \
    .join(referral_rewards.alias("rr"), col("ur.referral_reward_id") == col("rr.id"), "left") \
    .join(user_referral_statuses.alias("urs"), col("ur.user_referral_status_id") == col("urs.id"), "left") \
    .join(lead_logs.alias("ll"), 
          (col("ur.referee_id") == col("ll.lead_id")) & (col("ur.referral_source") == "Lead"), 
          "left")

# TimeAdjustment: Convert UTC to Local Timezone and Apply Source Category Logic
processed_df = joined_df \
    .withColumn("referral_at_local", from_utc_timestamp(col("ur.referral_at"), col("ul.timezone_homeclub"))) \
    .withColumn("transaction_at_local", from_utc_timestamp(col("pt.transaction_at"), col("pt.timezone_transaction"))) \
    .withColumn("reward_granted_at_local", 
        when(col("url.is_reward_granted") == True, 
             from_utc_timestamp(col("url.created_at"), col("ul.timezone_homeclub")))
        .otherwise(None)
    ) \
    .withColumn("referral_source_category", 
        when(col("ur.referral_source") == "User Sign Up", "Online")
        .when(col("ur.referral_source") == "Draft Transaction", "Offline")
        .when(col("ur.referral_source") == "Lead", col("ll.source_category"))
    )

# ---------------------------------------------------------
# 5. Basic business logic implementation to detect fraud
# ---------------------------------------------------------
final_df = processed_df.withColumn("is_business_logic_valid",
    when(
        # VALID CONDITION 1
        (col("rr.reward_value") > 0) &
        (col("urs.description") == "Berhasil") &
        col("ur.transaction_id").isNotNull() &
        (col("pt.transaction_status") == "PAID") &
        (col("pt.transaction_type") == "NEW") &
        (col("transaction_at_local") > col("referral_at_local")) &
        (month(col("transaction_at_local")) == month(col("referral_at_local"))) &
        (year(col("transaction_at_local")) == year(col("referral_at_local"))) &
        (col("ul.membership_expired_date") > col("transaction_at_local")) & 
        (col("ul.is_deleted") == False) &
        (col("url.is_reward_granted") == True), 
        True
    ).when(
        # VALID CONDITION 2
        col("urs.description").isin("Menunggu", "Tidak Berhasil") &
        (col("rr.reward_value").isNull() | (col("rr.reward_value") == 0)),
        True
    ).otherwise(False) # All invalid conditions automatically resolve to False here
)

# ---------------------------------------------------------
# 6. Output
# ---------------------------------------------------------
# Select and rename columns to match the requested final table format
output_df = final_df.select(
    col("url.id").alias("referral_details_id"),
    col("ur.referral_id"),
    col("ur.referral_source"),
    col("referral_source_category"),
    col("referral_at_local").cast("string").alias("referral_at"),          # <-- CAST ADDED
    col("ur.referrer_id"),
    col("ul.name").alias("referrer_name"),
    col("ul.phone_number").alias("referrer_phone_number"),
    col("ul.homeclub").alias("referrer_homeclub"),
    col("ur.referee_id"),
    col("ur.referee_name"),
    col("ur.referee_phone"),
    col("urs.description").alias("referral_status"),
    lit(30).alias("num_reward_days"),                             
    col("ur.transaction_id"),
    col("pt.transaction_status"),
    col("transaction_at_local").cast("string").alias("transaction_at"),    # <-- CAST ADDED
    col("pt.transaction_location"),
    col("pt.transaction_type"),
    col("ur.updated_at").cast("string").alias("updated_at"),               # <-- CAST ADDED
    col("reward_granted_at_local").cast("string").alias("reward_granted_at"), # <-- CAST ADDED
    col("is_business_logic_valid")
)

# Generate and save the report (coalesce to 1 to ensure a single CSV file)
output_df.dropDuplicates(["referral_id"]).toPandas().to_csv("output/referral_fraud_report.csv", index=False)

# ---------------------------------------------------------
# 7. Stop Spark session
# ---------------------------------------------------------
spark.stop()