from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("ExactlyOnce-Kontrol").getOrCreate()

df = spark.read.parquet("/kit/exactly_once_output_20261129")

print("Toplam cikti:", df.count())
print("Benzersiz event_id:", df.select("event_id").distinct().count())

df.groupBy("event_id").count().filter(
    F.col("count") > 1
).show(truncate=False)

beklenen = [f"EO-{i:04d}" for i in range(1, 51)]
mevcut = set(r["event_id"] for r in df.select("event_id").distinct().collect())

print("Eksik event_id:", sorted(set(beklenen) - mevcut))
print("Fazladan event_id:", sorted(mevcut - set(beklenen)))

spark.stop()
