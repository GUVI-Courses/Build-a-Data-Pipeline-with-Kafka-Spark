from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import StructType, StringType, LongType

# 1. Start Spark Session
spark = SparkSession.builder \
    .appName("KafkaSparkTransformations") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.4.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Read Kafka Stream
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "events") \
    .option("startingOffsets", "earliest") \
    .load()

# 3. Define Schema for JSON messages
schema = StructType() \
    .add("user", StringType()) \
    .add("action", StringType()) \
    .add("ts", LongType())

# 4. Parse JSON from Kafka "value"
json_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# 5. Filter only click events
filtered_df = json_df.filter(col("action") == "click")

# 6. Enrich with processing timestamp
enriched_df = filtered_df.withColumn("processed_time", current_timestamp())

# 7. Write to CSV sink
query = filtered_df.writeStream \
    .format("csv") \
    .option("path", "./output/") \
    .option("checkpointLocation", "/tmp/csv_checkpoint") \
    .outputMode("append") \
    .start()

query.awaitTermination()
