
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    from_utc_timestamp,
    window,
    min,
    date_format
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("LateCheckinAlert")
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

# 3. Read new events from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "campus-events")
    .option("startingOffsets", "latest")
    .load()
)

# 4. Convert Kafka JSON messages into columns
json_df = kafka_df.selectExpr("CAST(value AS STRING) AS json_value")

events_df = (
    json_df
    .select(from_json(col("json_value"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_ts", to_timestamp(col("eventTime")))
)

# 5. Keep valid check-in events
checkins_df = events_df.filter(
    col("eventType") == "check-in"
)

# 6. Convert UTC time to Algeria local time
local_checkins = checkins_df.withColumn(
    "local_time",
    from_utc_timestamp(col("event_ts"), "Africa/Algiers")
)

# 7. Find the first check-in for each student each day
first_checkins = (
    local_checkins
    .withWatermark("local_time", "2 minutes")
    .groupBy(
        window(col("local_time"), "1 day"),
        col("studentId")
    )
    .agg(min(col("local_time")).alias("first_checkin"))
)

# 8. Identify first check-ins after 08:15
late_alerts = (
    first_checkins
    .filter(date_format(col("first_checkin"), "HH:mm:ss") > "08:15:00")
    .select(
        "studentId",
        "first_checkin"
    )
)

# 9. Display alerts
query = (
    late_alerts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        "./checkpoint/late_checkin_alert"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

print("Late Check-in Alert System is running...")
print("Local campus time zone: Africa/Algiers")
print("Late check-in threshold: 08:15 AM")

query.awaitTermination()
