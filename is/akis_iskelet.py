# -*- coding: utf-8 -*-
"""AKIŞ HATTI İSKELETİ — Kafka → Spark Structured Streaming → pencereli sayım → çıktı.

Çalıştırma (iki ayrı terminalde):
  1) docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon iot --hiz 50
  2) docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot

Varsayılan hâliyle her 1 dakikalık pencerede anahtar başına olay sayısını konsola yazar.
"TODO" yerlerini doldurmanız ve kararlarınızı raporda gerekçelendirmeniz beklenir.
Bağlantılı haftalar: H3 (idempotentlik) · H10 (Kafka, ofset, teslim) · H11 (pencere, watermark, garanti)
"""

import argparse
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"],
                help="konsol: ekrana yaz · s3: Parquet olarak s3a://islenmis/akis/<sablon>/")
a = ap.parse_args()

KONU = {"log": "web-loglari", "satis": "satislar", "iot": "sensorler", "haber": "haberler"}[a.sablon]
ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]

# Şablonların alanları — TODO: kullanacağınız alanları ekleyin/çıkarın
SEMA = {
    "log":   "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING",
    "satis": "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING",
    "iot":   "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE",
    "haber": "olay_zamani STRING, haber_id STRING, kaynak STRING, kategori STRING, baslik STRING, metin STRING",
}[a.sablon]

spark = SparkSession.builder.appName(f"akis-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────

ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", "latest")
       .load())


# ── 2. JSON ayrıştırma ve veri doğrulama ──────────────────────────────────

olaylar = (
    ham.select(
        F.from_json(
            F.col("value").cast("string"),
            SEMA
        ).alias("o")
    )
    .select("o.*")
    .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
    .withColumn("islem_zamani", F.current_timestamp())
)

# Geçerli IoT olaylarını ayır
gecerli_olaylar = (
    olaylar
    .filter(F.col("olay_zamani").isNotNull())
    .filter(F.col("sensor_id").isNotNull())
    .filter(F.col("sensor_id") != "")
    .filter(F.col("bolge").isNotNull())
    .filter(F.col("bolge") != "")
    .filter(F.col("sicaklik").isNotNull())
    .filter(F.col("nem").isNotNull())
    .filter(F.col("titresim").isNotNull())
)

# Olay zamanı ile Spark işleme zamanı arasındaki gecikme
gecerli_olaylar = (
    gecerli_olaylar
    .withColumn(
        "gecikme_saniye",
        F.col("islem_zamani").cast("double") -
        F.col("olay_zamani").cast("double")
    )
)


# ── 3. Sorgu 1: Bölgesel olay sayısı ve ortalama gecikme ───────────────────

bolgesel_akis = (
    gecerli_olaylar
    .withWatermark("olay_zamani", "30 minutes")
    .groupBy(
        F.window("olay_zamani", "1 minute"),
        F.col("bolge")
    )
    .agg(
        F.count("*").alias("gecerli_olay_sayisi"),
        F.round(
            F.avg("gecikme_saniye"), 2
        ).alias("ortalama_gecikme_saniye")
    )
)


# ── 4. Sorgu 2: Bölgesel ortalama sensör ölçümleri ─────────────────────────

olcum_akisi = (
    gecerli_olaylar
    .withWatermark("olay_zamani", "30 minutes")
    .groupBy(
        F.window("olay_zamani", "1 minute"),
        F.col("bolge")
    )
    .agg(
        F.count("*").alias("olay_sayisi"),
        F.round(
            F.avg("sicaklik"), 2
        ).alias("ortalama_sicaklik"),
        F.round(
            F.avg("nem"), 2
        ).alias("ortalama_nem"),
        F.round(
            F.avg("titresim"), 3
        ).alias("ortalama_titresim")
    )
)


# ── 5. Çıktı ve streaming sorgularının başlatılması ────────────────────────

if a.cikti == "konsol":

    # Sorgu 1: Gerekli alanları göster
    bolgesel_akis_gorunum = bolgesel_akis.select(
        F.date_format(
            F.col("window.start"), "yyyy-MM-dd HH:mm:ss"
        ).alias("pencere_baslangic"),
        F.date_format(
            F.col("window.end"), "HH:mm:ss"
        ).alias("pencere_bitis"),
        F.col("bolge"),
        F.col("gecerli_olay_sayisi"),
        F.col("ortalama_gecikme_saniye")
    )

    # Sorgu 2: Bölgesel sensör ortalamalarını göster
    olcum_akisi_gorunum = olcum_akisi.select(
        F.date_format(
            F.col("window.start"), "yyyy-MM-dd HH:mm:ss"
        ).alias("pencere_baslangic"),
        F.date_format(
            F.col("window.end"), "HH:mm:ss"
        ).alias("pencere_bitis"),
        F.col("bolge"),
        F.col("olay_sayisi"),
        F.col("ortalama_sicaklik"),
        F.col("ortalama_nem"),
        F.col("ortalama_titresim")
    )

    # İlk sorgunun konsol çıktısı
    sorgu1 = (
        bolgesel_akis_gorunum.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .queryName("Bolgesel_Olay_Gecikme")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # İkinci sorgunun konsol çıktısı
    sorgu2 = (
        olcum_akisi_gorunum.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .queryName("Bolgesel_Sensor_Olcumleri")
        .trigger(processingTime="10 seconds")
        .start()
    )


    # Deney ölçümü: Watermark sonrasında kabul edilen toplam geçerli olay
    toplam_sayim_akisi = (
        gecerli_olaylar
        .withWatermark("olay_zamani", "30 minutes")
        .groupBy(F.window("olay_zamani", "1 minute"))
        .agg(
            F.count("*").alias("gecerli_olay_sayisi")
        )
    )

    sorgu3 = (
        toplam_sayim_akisi
        .select(
            F.date_format(
                F.col("window.start"), "yyyy-MM-dd HH:mm:ss"
            ).alias("pencere_baslangic"),
            F.date_format(
                F.col("window.end"), "HH:mm:ss"
            ).alias("pencere_bitis"),
            F.col("gecerli_olay_sayisi")
        )
        .writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("numRows", 50)
        .queryName("Watermark_Toplam_Sayim")
        .trigger(processingTime="10 seconds")
        .start()
    )


else:
    
    # Birinci sorgu: Bölgesel olay sayısı ve gecikme
    sorgu1 = (
        bolgesel_akis.writeStream
        .outputMode("append")
        .format("parquet")
        .option(
            "path",
            "s3a://islenmis/akis/iot/bolgesel_olay_gecikme/"
        )
        .option(
            "checkpointLocation",
            "s3a://islenmis/_checkpoint/iot/bolgesel_olay_gecikme/"
        )
        .queryName("bolgesel_olay_gecikme")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # İkinci sorgu: Bölgesel ortalama sensör ölçümleri
    sorgu2 = (
        olcum_akisi.writeStream
        .outputMode("append")
        .format("parquet")
        .option(
            "path",
            "s3a://islenmis/akis/iot/bolgesel_sensor_olcumleri/"
        )
        .option(
            "checkpointLocation",
            "s3a://islenmis/_checkpoint/iot/bolgesel_sensor_olcumleri/"
        )
        .queryName("bolgesel_sensor_olcumleri")
        .trigger(processingTime="30 seconds")
        .start()
    )


# Her iki sorgunun da çalışmasını bekle
spark.streams.awaitAnyTermination()
