from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.functions import from_json, col

def main():
    spark = SparkSession.builder \
        .appName("KafkaToIcebergIngestion") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.my_catalog", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.my_catalog.type", "hadoop") \
        .config("spark.sql.catalog.my_catalog.warehouse", "s3a://warehouse/") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()

    # Define schema for the incoming JSON data
    schema = StructType([
        StructField("user_id", StringType(), True),
        StructField("event_time", StringType(), True),  # Keep as string for parsing
        StructField("event_type", StringType(), True),
        StructField("url", StringType(), True),
        StructField("ip_address", StringType(), True),
        StructField("user_agent", StringType(), True)
    ])

    # Read from Kafka (batch or availableNow for streaming)
    # Using readStream with trigger(availableNow=True) to process new data and terminate
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "clickstream") \
        .option("startingOffsets", "earliest") \
        .load()

    # Parse JSON
    parsed_df = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    # Cast event_time to timestamp
    parsed_df = parsed_df.withColumn("event_time", col("event_time").cast("timestamp"))

    # Write to Iceberg
    # Ensure database/namespace exists
    spark.sql("CREATE NAMESPACE IF NOT EXISTS my_catalog.bronze")
    
    # We use writeStream because we read via readStream
    # Using trigger(availableNow=True) allows it to run as a batch process via Airflow
    query = parsed_df.writeStream \
        .format("iceberg") \
        .outputMode("append") \
        .trigger(availableNow=True) \
        .option("checkpointLocation", "s3a://warehouse/checkpoints/clickstream/") \
        .toTable("my_catalog.bronze.clickstream")

    query.awaitTermination()

if __name__ == "__main__":
    main()
