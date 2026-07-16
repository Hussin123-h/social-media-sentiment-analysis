import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

# Add project root to sys.path to resolve imports for sql, config, models
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

# =========================================================
# Spark Session
# =========================================================
spark = (
    SparkSession.builder
    .appName("SocialMediaSentimentPipeline")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# =========================================================
# Kafka Source
# =========================================================
raw_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        "kafka1:19092,kafka2:19093,kafka3:19094"
    )
    .option("subscribe", "tesla_raw")
    .option("startingOffsets", "latest")
    .load()
)

# =========================================================
# Convert Kafka bytes → JSON string
# =========================================================
messages_df = raw_df.selectExpr(
    "CAST(value AS STRING) AS json_data",
    "timestamp AS kafka_timestamp"
)

# =========================================================
# IMPORT PIPELINE MODULES
# =========================================================
from parser import parse_kafka_messages
from cleaner import clean_dataframe
from sentiment import enrich_with_sentiment
from silver_writer import write_to_silver
from postgres_writer import write_to_postgres

# =========================================================
# STREAM PROCESSING FUNCTION
# =========================================================
def process_batch(batch_df, batch_id):

    # -----------------------------------------------------
    # 1 & 2. Parse JSON and Normalize Schema
    # -----------------------------------------------------
    normalized_df = parse_kafka_messages(batch_df)

    # -----------------------------------------------------
    # 3. Clean Data
    # -----------------------------------------------------
    cleaned_df = clean_dataframe(normalized_df)

    # -----------------------------------------------------
    # 4. Sentiment + Keywords
    # -----------------------------------------------------
    enriched_df = enrich_with_sentiment(cleaned_df)

    # -----------------------------------------------------
    # 5. Write to HDFS (Silver Layer)
    # -----------------------------------------------------
    write_to_silver(enriched_df, "/data/social_media_sentiment/silver", batch_id)

    # -----------------------------------------------------
    # 6. Write to PostgreSQL (Live + Aggregations)
    # -----------------------------------------------------
    write_to_postgres(enriched_df, batch_id)


# =========================================================
# START STREAM
# =========================================================
query = (
    messages_df.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", "/data/social_media_sentiment/checkpoints/kafka")
    .outputMode("append")
    .start()
)

query.awaitTermination()