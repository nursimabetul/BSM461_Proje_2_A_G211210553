#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Z8 / Adım 11.5 — yeniden başlatma deneyi (Kişi 2).

İki kip:
  --kip akis      Kafka konusunu olduğu gibi S3'e Parquet olarak yazar (append, checkpoint S3'te).
                  Deney sırasında Spark kapsayıcısı zorla yeniden başlatılır, iş AYNI checkpoint ile yeniden açılır.
  --kip dogrula   Toplu okuma: S3 çıktısındaki satırları Kafka'daki mesajlarla karşılaştırır (kayıp / çift)
                  ve sonucu JSON olarak yazar.

Çift kontrolü Kafka koordinatıyla (bölüm, ofset) yapılır: aynı (bölüm, ofset) iki kez yazıldıysa çift sayımdır.
Üreticinin kasıtlı tekrarları farklı ofsetlere düştüğü için bunlarla karışmaz.
"""
import argparse, json, os
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--kip", choices=["akis", "dogrula"], required=True)
ap.add_argument("--konu", default="k2_restart")
ap.add_argument("--yol", default="s3a://islenmis/kisi2_restart")
ap.add_argument("--rapor", default="kanit/akis-deneyi/R_dogrulama.json")
a = ap.parse_args()
CIKTI, CHECKPOINT = f"{a.yol}/cikti", f"{a.yol}/_checkpoint"

spark = SparkSession.builder.appName(f"kisi2-restart-{a.kip}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
KAFKA = {"kafka.bootstrap.servers": "kafka:29092", "subscribe": a.konu, "startingOffsets": "earliest"}

if a.kip == "akis":
    q = (spark.readStream.format("kafka").options(**KAFKA).load()
         .select("partition", "offset", F.col("value").cast("string").alias("deger"), "timestamp")
         .writeStream.format("parquet").outputMode("append")
         .option("path", CIKTI).option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime="5 seconds").queryName("kisi2_restart").start())
    print(f"restart akışı başladı: {a.konu} → {CIKTI} (checkpoint {CHECKPOINT})", flush=True)
    q.awaitTermination()
else:
    kafka = spark.read.format("kafka").options(**KAFKA).option("endingOffsets", "latest").load().select("partition", "offset")
    s3 = spark.read.parquet(CIKTI)                                # _spark_metadata günlüğünden okunur
    n_kafka, n_s3 = kafka.count(), s3.count()
    benzersiz = s3.select("partition", "offset").distinct().count()
    eksik = kafka.join(s3.select("partition", "offset").distinct(), ["partition", "offset"], "left_anti").count()
    fazla = s3.select("partition", "offset").distinct().join(kafka, ["partition", "offset"], "left_anti").count()
    # metadata günlüğünü yok sayıp klasördeki bütün parquet dosyalarını doğrudan okumak (yarım kalan toplu görünür mü?)
    hadoop = spark._jvm.org.apache.hadoop.fs
    fs = hadoop.FileSystem.get(spark._jvm.java.net.URI(CIKTI), spark._jsc.hadoopConfiguration())
    dosyalar = [str(s.getPath()) for s in fs.listStatus(hadoop.Path(CIKTI)) if str(s.getPath().getName()).endswith(".parquet")]
    ham_satir = spark.read.parquet(*dosyalar).count() if dosyalar else 0
    metadata = [str(s.getPath().getName()) for s in fs.listStatus(hadoop.Path(CIKTI + "/_spark_metadata"))]
    sonuc = {"konu": a.konu, "kafka_mesaj": n_kafka, "s3_satir_metadata_ile": n_s3, "s3_benzersiz_bolum_ofset": benzersiz,
             "eksik_kafkada_var_s3te_yok": eksik, "fazla_s3te_var_kafkada_yok": fazla, "cift_ayni_ofset": n_s3 - benzersiz,
             "klasordeki_parquet_dosyasi": len(dosyalar), "klasordeki_tum_dosyalarin_satiri": ham_satir,
             "metadata_toplu_sayisi": len([m for m in metadata if not m.startswith(".")])}
    os.makedirs(os.path.dirname(os.path.join("/kit", a.rapor)), exist_ok=True)
    with open(os.path.join("/kit", a.rapor), "w", encoding="utf-8") as f:
        json.dump(sonuc, f, ensure_ascii=False, indent=1)
    print("SONUC " + json.dumps(sonuc, ensure_ascii=False), flush=True)
