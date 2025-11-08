from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# 1. Create Spark session
spark = SparkSession.builder \
    .appName("TrafficStreamingConsumerCSV") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.4.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Define schema (based on Kaggle Traffic dataset)
schema = StructType([
    StructField("ID", StringType(), True),
    StructField("DateTime", StringType(), True),
    StructField("Junction", IntegerType(), True),
    StructField("Vehicles", IntegerType(), True)
])

# 3. Read stream from Kafka
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "traffic-events") \
    .option("startingOffsets", "earliest") \
    .load()

# 4. Decode Kafka message value as JSON string
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_str")

# 5. Parse JSON into DataFrame
df_json = df_parsed.select(from_json(col("json_str"), schema).alias("data")).select("data.*")

# 6. Transformation: filter high traffic events
df_filtered = df_json.filter(col("Vehicles") > 20)

# 7. Write processed stream into CSV files
query = df_filtered.writeStream \
    .outputMode("append") \
    .format("csv") \
    .option("path", "./output/traffic_output") \
    .option("checkpointLocation", "./output/traffic_checkpoint") \
    .option("header", "true") \
    .start()

query.awaitTermination()
