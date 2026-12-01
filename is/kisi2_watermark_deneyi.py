#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Z8 / Adım 11.4 — watermark deneyi (Kişi 2).

Aynı Kafka akışını DÖRT watermark süresiyle (5, 10, 20, 30 dk) AYNI ANDA sayar; böylece dört ayar aynı olayları
aynı sırayla görür. Geçerli olay tanımı ve 1 dakikalık olay zamanı penceresi is/akis_iskelet.py ile aynıdır
(Watermark_Toplam_Sayim sorgusu; orada watermark 30 dk sabit).

Her mikro-toplunun çıktısı (update kipi: güncellenen pencere sayıları) bir JSON Lines dosyasına eklenir.
Bir pencerenin son değeri o pencerenin nihai sayımıdır; nihai sayımların toplamı, watermark'ı geçip sayılan olaydır.

  docker compose exec spark spark-submit is/kisi2_watermark_deneyi.py --konu k2_wm15 --cikti kanit/akis-deneyi/W15
"""
import argparse, json, os, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--cikti", required=True, help="depo köküne göre klasör (kapsayıcıda /kit altına yazılır)")
ap.add_argument("--watermark", default="5,10,20,30", help="dakika, virgülle")
a = ap.parse_args()

KOK = "/kit"
CIK = os.path.join(KOK, a.cikti); os.makedirs(CIK, exist_ok=True)
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"

spark = SparkSession.builder.appName(f"kisi2-watermark-{a.konu}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
ham = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu).option("startingOffsets", "earliest").load())
olay = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
        .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
gecerli = (olay.filter(F.col("olay_zamani").isNotNull())
           .filter(F.col("sensor_id").isNotNull() & (F.col("sensor_id") != ""))
           .filter(F.col("bolge").isNotNull() & (F.col("bolge") != ""))
           .filter(F.col("sicaklik").isNotNull() & F.col("nem").isNotNull() & F.col("titresim").isNotNull()))


def yazici(dk):
    yol = os.path.join(CIK, f"wm{dk:02d}_toplular.jsonl")

    def yaz(df, batch_id):
        satirlar = [{"pencere": r["p"], "sayi": int(r["n"])} for r in df.collect()]
        with open(yol, "a", encoding="utf-8") as f:
            f.write(json.dumps({"watermark_dk": dk, "batch": batch_id, "zaman": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                "guncellenen": satirlar}, ensure_ascii=False) + "\n")
    return yaz


sorgular = []
for dk in [int(x) for x in a.watermark.split(",")]:
    sayim = (gecerli.withWatermark("olay_zamani", f"{dk} minutes")
             .groupBy(F.window("olay_zamani", "1 minute"))
             .agg(F.count("*").alias("n"))
             .select(F.date_format("window.start", "yyyy-MM-dd'T'HH:mm:ss").alias("p"), "n"))
    sorgular.append(sayim.writeStream.outputMode("update").foreachBatch(yazici(dk))
                    .trigger(processingTime="10 seconds").queryName(f"wm{dk:02d}").start())
print(f"watermark deneyi başladı: konu={a.konu}, watermark={a.watermark} dk, çıktı={CIK}", flush=True)
spark.streams.awaitAnyTermination()
