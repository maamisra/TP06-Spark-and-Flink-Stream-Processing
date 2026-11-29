

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count
)
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType
)

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("CampusEventsStreaming")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Define JSON schema
schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

# 3. Read events from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "campus-events")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Convert Kafka values to JSON
json_df = kafka_df.selectExpr(
    "CAST(value AS STRING) AS json_value"
)

# 5. Parse JSON
events_df = (
    json_df
    .select(from_json(col("json_value"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_ts", to_timestamp(col("eventTime")))
)

# 6. Filter check-in events
checkins_df = events_df.filter(
    col("eventType") == "check-in"
)

# 7. Apply watermark
watermarked_df = checkins_df.withWatermark(
    "event_ts", "30 seconds"
)

# 8. Group by one-minute window and department
attendance_df = (
    watermarked_df
    .groupBy(
        window(col("event_ts"), "2 minutes", "1 minute"),
        col("department")
    )
    .agg(count("*").alias("checkin_count"))
)

# 9. Start streaming query
query = (
    attendance_df.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/attendance_sliding"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

print("Spark Structured Streaming is running...")
query.awaitTermination()
