# -*- coding: utf-8 -*-
"""Kisi 3'un IoT sorgularini MongoDB update sink'ine baglar (Adim 8).

is/akis_iskelet.py DEGISTIRILMEZ. Oradaki okuma, dogrulama ve iki
aggregation aynen kullanilir. S3 append checkpoint'lerinden ayri checkpoint.
Sonuclar guncellenebilir/provizyoneldir; watermark sonrasi kesin sonuc
veya uc uca exactly-once garantisi olarak sunulmaz.
"""
import argparse
import hashlib
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from pymongo import MongoClient, ReturnDocument, ReplaceOne
from pymongo.errors import DuplicateKeyError
from pymongo.write_concern import WriteConcern
from pyspark.sql import SparkSession, functions as F

SOURCE_HASH = "c8ad1c177f606f89ce9820a0b2029c1e639d0a337340e7a7cade7cf8ecdce885"
COLLECTIONS = {"bolgesel_olay_gecikme": "akis_bolgesel_olay_gecikme",
               "bolgesel_sensor_olcumleri": "akis_bolgesel_sensor_olcumleri"}


def now():
    stamp = datetime.now(timezone.utc)
    return stamp.replace(microsecond=(stamp.microsecond // 1000) * 1000)


def utc(value):
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    value = value.astimezone(timezone.utc)
    return value.replace(microsecond=(value.microsecond // 1000) * 1000)


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      default=lambda v: v.isoformat(), allow_nan=False)


def verify_replay(expected, first_read, second_read, first_count, second_count, second_upserts):
    """Idempotent sonuc: belge artisi yok, iki okumada da anahtar/alanlar ayni.

    MongoDB'nin modified_count bilgisi ayri gozlemdir; BSON alan sirasi
    gibi temsil farklari nedeniyle tek basina sonuc tutarsizligi sayilmaz.
    """
    key = lambda doc: doc["_id"]
    wanted = sorted(expected, key=key)
    if sorted(first_read, key=key) != wanted:
        raise RuntimeError("Ilk yazim geri okumasinda Spark/MongoDB icerigi farkli.")
    if sorted(second_read, key=key) != wanted:
        raise RuntimeError("Ikinci yazim geri okumasinda Spark/MongoDB icerigi farkli.")
    if first_count != second_count or second_upserts != 0:
        raise RuntimeError(f"Tekrar yazim belge artirdi: ilk={first_count}, ikinci={second_count}, yeni={second_upserts}.")


def kur_sorgular(spark):
    # Asagidaki DataFrame ifadeleri incelenen akis_iskelet.py'den alinmistir.
    KONU = "sensorler"
    SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
    ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", KONU)
           .option("startingOffsets", "latest")
           .load())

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

    gecerli_olaylar = (
        gecerli_olaylar
        .withColumn(
            "gecikme_saniye",
            F.col("islem_zamani").cast("double") -
            F.col("olay_zamani").cast("double")
        )
    )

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
    return {"bolgesel_olay_gecikme": bolgesel_akis,
            "bolgesel_sensor_olcumleri": olcum_akisi}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--akis-kimligi", default="G211210553_mongo_v1")
    args = parser.parse_args()
    stream_id = args.akis_kimligi
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,70}", stream_id):
        raise RuntimeError("Akis kimligi 1-70 harf/rakam/alt cizgi/tire olmali.")
    peer = Path("/kit/is/akis_iskelet.py")
    peer_text = peer.read_text(encoding="utf-8-sig").replace("\r\n", "\n")
    if hashlib.sha256(peer_text.encode()).hexdigest() != SOURCE_HASH:
        raise RuntimeError("Arkadasin akis dosyasi incelenen surumden farkli. Sorgulari tekrar karsilastirmadan baslatilmadi.")
    session_id = uuid.uuid4().hex
    self_hash = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    checkpoint_base = "s3a://islenmis/_checkpoint/iot_mongo/" + stream_id
    client = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=5000,
                         socketTimeoutMS=15000, tz_aware=True)
    db = client.get_database("bsm461_iot", write_concern=WriteConcern(w=1, j=True))
    lease_id = "kilit:" + stream_id
    queries = []
    spark = None
    acquired = False
    evidence = Path("/kit/kanit/olcumler")
    evidence.mkdir(parents=True, exist_ok=True)
    try:
        client.admin.command("ping")
        try:
            db.akis_meta.find_one_and_update(
                {"_id": lease_id, "$or": [{"bitis": {"$lt": now()}}, {"sahip": session_id}]},
                {"$set": {"sahip": session_id, "bitis": now() + timedelta(seconds=90), "pid": os.getpid()}},
                upsert=True, return_document=ReturnDocument.AFTER)
            acquired = True
        except DuplicateKeyError:
            raise RuntimeError("Bu kimlikle baska bir akis calisiyor veya kilidi henuz dolmadi. Ikinci yazici baslatilmadi.")
        config_id = "tanim:" + stream_id
        definition = db.akis_meta.find_one({"_id": config_id})
        if definition and definition.get("kaynak_kod_sha256") != SOURCE_HASH:
            raise RuntimeError("Ayni checkpoint kimligiyle sorgu mantigi degistirilemez.")
        db.akis_meta.update_one({"_id": config_id}, {"$setOnInsert": {
            "akis_id": stream_id, "kaynak_kod_sha256": SOURCE_HASH, "olusturma_zamani": now(),
            "checkpoint_taban": checkpoint_base, "pencere": "1 minute", "watermark": "30 minutes",
            "cikti_modu": "update", "sonuc_turu": "guncellenebilir", "konu": "sensorler"}}, upsert=True)
        for collection_name in COLLECTIONS.values():
            db[collection_name].create_index([("akis_id", 1), ("pencere_baslangic", 1),
                                              ("pencere_bitis", 1), ("bolge", 1)],
                                             unique=True, name="akis_pencere_bolge")

        def check_lease():
            if not db.akis_meta.find_one({"_id": lease_id, "sahip": session_id, "bitis": {"$gt": now()}}):
                raise RuntimeError("Yazici kilidi kaybedildi; bu oturum yazamaz.")

        def sink_factory(query_name):
            collection = db[COLLECTIONS[query_name]]
            checkpoint = checkpoint_base + "/" + query_name

            def write_batch(batch, batch_id):
                check_lease()
                batch_id = int(batch_id)
                progress_id = stream_id + ":" + query_name
                prior = db.akis_meta.find_one({"_id": progress_id})
                if prior and batch_id < prior.get("batch_id", -1):
                    raise RuntimeError("Checkpoint batch'i MongoDB'den geride. Checkpoint silindiyse ayni akis kimligini tekrar kullanmayin.")
                rows = batch.select(F.col("window.start").alias("pencere_baslangic"),
                                    F.col("window.end").alias("pencere_bitis"),
                                    *[c for c in batch.columns if c != "window"]).limit(10001).collect()
                if len(rows) > 10000:
                    raise RuntimeError("Bir batch'te 10000'den fazla ozet var; toplama limiti asildi, kismi aktarim yapilmadi.")
                stamp = now()
                docs = []
                for row in rows:
                    doc = row.asDict(recursive=True)
                    doc["pencere_baslangic"] = utc(doc["pencere_baslangic"])
                    doc["pencere_bitis"] = utc(doc["pencere_bitis"])
                    natural = [stream_id, query_name, doc["pencere_baslangic"], doc["pencere_bitis"], doc["bolge"]]
                    doc.update(_id=hashlib.sha256(canonical(natural).encode()).hexdigest(),
                               akis_id=stream_id, batch_id=batch_id,
                               yazim_zamani=stamp, sonuc_turu="guncellenebilir")
                    # MongoDB _id alanini basa tasir. Gonderimde de ayni,
                    # kararlı alan sirasi kullanilir; olcum alanlari degismez.
                    docs.append({"_id": doc["_id"], **{k: doc[k] for k in sorted(doc) if k != "_id"}})
                if len({doc["_id"] for doc in docs}) != len(docs):
                    raise RuntimeError("Ayni batch'te tekrar pencere/b bolge anahtari.")
                before = collection.count_documents({"akis_id": stream_id})
                if docs:
                    # ARTIRMA YOK: Spark'in tam pencere degeri ayni anahtara yazilir.
                    collection.bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs], ordered=False)
                    first = collection.count_documents({"akis_id": stream_id})
                    first_read = list(collection.find({"_id": {"$in": [d["_id"] for d in docs]}}))
                    second_write = collection.bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs], ordered=False)
                    second = collection.count_documents({"akis_id": stream_id})
                    found = list(collection.find({"_id": {"$in": [d["_id"] for d in docs]}}))
                    verify_replay(docs, first_read, found, first, second, second_write.upserted_count)
                    replay_modified = second_write.modified_count
                else:
                    first = second = before
                    replay_modified = 0
                check_lease()
                proof = {"_id": progress_id + ":" + str(batch_id), "akis_id": stream_id,
                         "sorgu": query_name, "batch_id": batch_id, "ozet_satir": len(docs),
                         "onceki_belge": before, "ilk_yazim_belge": first, "tekrar_yazim_belge": second,
                         "tekrar_yazim_artisi": second - first, "icerik_dogrulandi": True,
                         "ikinci_yazim_modified_count": replay_modified,
                         "ikinci_yazma_test_edildi": bool(docs), "yazim_zamani": stamp,
                         "checkpoint": checkpoint, "kaynak_kod_sha256": SOURCE_HASH,
                         "baglanti_kodu_sha256": self_hash, "oturum": session_id,
                         "not": "Tam pencere degerleri upsert edildi. Kaynak duplicate olaylar arkadasin sorgusunda oldugu gibi sayilir. Tekrar sink yazimi belge artirmadi; uc uca exactly-once iddiasi degil."}
                db.akis_yazma_kanit.replace_one({"_id": proof["_id"]}, proof, upsert=True)
                progress = dict(proof, _id=progress_id)
                progress["son_dolu_batch"] = batch_id if docs else (prior or {}).get("son_dolu_batch")
                db.akis_meta.replace_one({"_id": progress_id}, progress, upsert=True)
                all_progress = [db.akis_meta.find_one({"_id": stream_id + ":" + name}) for name in COLLECTIONS]
                ready = all(p and p.get("son_dolu_batch") is not None for p in all_progress)
                db.akis_meta.replace_one({"_id": "aktif_akis"}, {
                    "_id": "aktif_akis", "akis_id": stream_id, "durum": "veri_var" if ready else "veri_bekleniyor",
                    "kaynak_kod_sha256": SOURCE_HASH, "checkpoint_taban": checkpoint_base,
                    "pencere_saniye": 60, "watermark_dakika": 30, "tetikleme_saniye": 10,
                    "sonuc_turu": "guncellenebilir", "son_aktarim": stamp,
                    "koleksiyonlar": COLLECTIONS,
                    "not": "Iki sorgu ayri mikro-batch'lerle guncellenir; aralarinda ortak transaction yok."}, upsert=True)
                if docs:
                    out = evidence / ("iot_akis_mongo_" + stream_id + "_" + query_name + "_son.json")
                    temp = out.with_suffix(".tmp")
                    temp.write_text(json.dumps(proof, ensure_ascii=False, indent=2, default=lambda v: v.isoformat()), encoding="utf-8")
                    temp.replace(out)
                    print(f"MONGO | {query_name} | batch={batch_id} | ozet={len(docs)} | toplam_belge={second} | tekrar_artis=0 | icerik=AYNI", flush=True)

            return write_batch

        spark = SparkSession.builder.appName("iot-mongo-" + stream_id).getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.shuffle.partitions", "8")
        frames = kur_sorgular(spark)
        for name, frame in frames.items():
            query = frame.writeStream.outputMode("update").foreachBatch(sink_factory(name)).option(
                "checkpointLocation", checkpoint_base + "/" + name
            ).queryName("mongo_" + name).trigger(processingTime="10 seconds").start()
            queries.append(query)
        print("Akis kimligi:", stream_id, flush=True)
        print("Iki sorgu baslatildi. Kafka ilk ofsetlerinin hazirlanmasi bekleniyor...", flush=True)
        print("Bu pencereyi acik birakin; veri ureticisi ayri PowerShell'de calisacak.", flush=True)
        announced = False
        renew_at = time.monotonic() + 10
        while True:
            for query in queries:
                if not query.isActive:
                    error = query.exception()
                    raise RuntimeError("Akis sorgusu durdu: " + query.name + " / " + str(error))
            if not announced and all(query.lastProgress is not None for query in queries):
                print("AKIS HAZIR - SIMDI AYRI POWERSHELL'DE VERI URETICISINI BASLATABILIRIZ.", flush=True)
                announced = True
            if time.monotonic() >= renew_at:
                res = db.akis_meta.update_one({"_id": lease_id, "sahip": session_id},
                                             {"$set": {"bitis": now() + timedelta(seconds=90)}})
                if res.matched_count != 1:
                    raise RuntimeError("Akis kilidi kaybedildi.")
                renew_at = time.monotonic() + 10
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nAkis durduruluyor; checkpoint ve MongoDB sonuclari korunuyor.", flush=True)
    finally:
        for query in queries:
            try:
                query.stop()
            except Exception:
                pass
        if spark is not None:
            spark.stop()
        if acquired:
            db.akis_meta.delete_one({"_id": lease_id, "sahip": session_id})
        client.close()


if __name__ == "__main__":
    main()
