from pyspark.sql import SparkSession, functions as F, types as T

spark = (
    SparkSession.builder
    .appName("ExactlyOnce-Dogrulama")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("sensor_id", T.StringType(), True),
    T.StructField("bolge", T.StringType(), True),
    T.StructField("sicaklik", T.DoubleType(), True),
    T.StructField("nem", T.DoubleType(), True),
    T.StructField("titresim", T.DoubleType(), True)
])

ham = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "exactly-once-test")
    .option("startingOffsets", "earliest")
    .load()
)

olaylar = (
    ham.select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("olay"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset")
    )
    .select("olay.*", "kafka_partition", "kafka_offset")
    .filter(F.col("event_id").isNotNull())
)

sorgu = (
    olaylar.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "/kit/exactly_once_output_20261129")
    .option(
        "checkpointLocation",
        "/kit/exactly_once_checkpoint_20261129"
    )
    .trigger(processingTime="5 seconds")
    .queryName("exactly_once_dogrulama")
    .start()
)

print("Exactly-once dogrulama akisi baslatildi.")
sorgu.awaitTermination()
