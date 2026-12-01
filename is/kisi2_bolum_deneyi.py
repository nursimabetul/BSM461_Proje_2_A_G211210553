#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Z5 / Bölüm 7 — karıştırma bölüm sayısı deneyi, kayıtlı tekrar (Kişi 2).

Kişi 3'ün 8 ↔ 16 `spark.sql.shuffle.partitions` karşılaştırmasını ham kayıtla yeniden yapar.
Sorgular `is/toplu_is.py`'deki iki toplu sorunun AYNISIDIR (temiz Delta tablosu + sensör boyut tablosu):
  Toplu 1 = model_analizi + yil_sensor_analizi  (collect)
  Toplu 2 = saatlik_analiz + gece_gunduz_fark   (collect)
toplu_is.py ile aynı şekilde zamanlanır, yalnız explain dosyası yazımı süreye dahil edilmez.

Bir çağrı = yeni bir Spark oturumu (yeni JVM), tek bir bölüm sayısı:
  --isinma kez ısınma (kaydedilir ama ölçüme girmez) + 1 ölçüm.
Sarmalayıcı betik (kanit/bolum-deneyi/k5_bolum_deneyi.sh) 8 ve 16'yı sırayla dönüşümlü çağırır;
böylece makinenin zamanla değişen durumu iki ayara eşit dağılır.

Her koşuda sonuçların özeti (satır sayısı + içerik özeti) de yazılır: iki ayar aynı cevabı vermeli.
Görev sayıları Spark durum izleyicisinden (statusTracker) alınır.
"""
import argparse, hashlib, json, os, time
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bolum", type=int, required=True, help="spark.sql.shuffle.partitions")
ap.add_argument("--tur", type=int, required=True, help="tur numarası (1, 2, 3 ...)")
ap.add_argument("--isinma", type=int, default=1)
ap.add_argument("--cikti", required=True, help="JSON satırlarının ekleneceği dosya")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"kisi2-bolum-{a.bolum}-tur{a.tur}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", str(a.bolum))
sc = spark.sparkContext
st = sc.statusTracker()

TABLO = "s3a://tablolar/iot"
BOYUT_YOLU = "s3a://ham/boyut/iot/sensorler.csv"
SICAKLIK_ESIGI, TITRESIM_ESIGI = 35.19, 0.325        # toplu_is.py ile aynı


def sorgular():
    """toplu_is.py'deki sorgu tanımları (değiştirilmeden)."""
    temiz_tablo = spark.read.format("delta").load(TABLO)
    sensorler = (spark.read.option("header", True).option("inferSchema", True).csv(BOYUT_YOLU)
                 .select("sensor_id", "model", "kurulum_yili", F.col("bolge").alias("sensor_bolge")))
    birlesik = temiz_tablo.join(sensorler, on="sensor_id", how="inner")
    birlesik = (birlesik
                .withColumn("sicaklik_anomali", F.when(F.col("sicaklik") > SICAKLIK_ESIGI, 1).otherwise(0))
                .withColumn("titresim_anomali", F.when(F.col("titresim") > TITRESIM_ESIGI, 1).otherwise(0))
                .withColumn("anomali", F.when((F.col("sicaklik") > SICAKLIK_ESIGI) |
                                              (F.col("titresim") > TITRESIM_ESIGI), 1).otherwise(0)))
    model_analizi = (birlesik.groupBy("model")
                     .agg(F.count("*").alias("toplam_kayit"),
                          F.sum("sicaklik_anomali").alias("sicaklik_anomali_sayisi"),
                          F.sum("titresim_anomali").alias("titresim_anomali_sayisi"),
                          F.sum("anomali").alias("toplam_anomali"))
                     .withColumn("anomali_orani", F.round(100 * F.col("toplam_anomali") / F.col("toplam_kayit"), 2))
                     .orderBy(F.desc("anomali_orani")))
    sensor_oranlari = (birlesik.groupBy("sensor_id", "model", "kurulum_yili")
                       .agg(F.count("*").alias("sensor_toplam_kayit"), F.sum("anomali").alias("sensor_anomali_sayisi"))
                       .withColumn("sensor_anomali_orani",
                                   100 * F.col("sensor_anomali_sayisi") / F.col("sensor_toplam_kayit")))
    yil_sensor_analizi = (sensor_oranlari.groupBy("kurulum_yili")
                          .agg(F.countDistinct("sensor_id").alias("sensor_sayisi"),
                               F.round(F.avg("sensor_anomali_orani"), 2).alias("ortalama_sensor_anomali_orani"))
                          .orderBy("kurulum_yili"))
    saatlik_veri = birlesik.select(F.col("sensor_bolge").alias("bolge"), F.hour("olay_zamani").alias("saat"),
                                   "sicaklik", "nem")
    saatlik_analiz = (saatlik_veri.groupBy("bolge", "saat")
                      .agg(F.round(F.avg("sicaklik"), 2).alias("ortalama_sicaklik"),
                           F.round(F.avg("nem"), 2).alias("ortalama_nem"),
                           F.count("*").alias("olay_sayisi"))
                      .orderBy("bolge", "saat"))
    donemli = saatlik_veri.withColumn("donem", F.when((F.col("saat") >= 6) & (F.col("saat") < 18), "Gunduz")
                                      .otherwise("Gece"))
    gunduz = (donemli.filter(F.col("donem") == "Gunduz").groupBy("bolge")
              .agg(F.avg("sicaklik").alias("gunduz_sicaklik"), F.avg("nem").alias("gunduz_nem")))
    gece = (donemli.filter(F.col("donem") == "Gece").groupBy("bolge")
            .agg(F.avg("sicaklik").alias("gece_sicaklik"), F.avg("nem").alias("gece_nem")))
    gece_gunduz_fark = (gunduz.join(gece, on="bolge", how="inner")
                        .withColumn("sicaklik_farki", F.round(F.abs(F.col("gunduz_sicaklik") - F.col("gece_sicaklik")), 2))
                        .withColumn("nem_farki", F.round(F.abs(F.col("gunduz_nem") - F.col("gece_nem")), 2))
                        .select("bolge", F.round("gunduz_sicaklik", 2).alias("gunduz_ort_sicaklik"),
                                F.round("gece_sicaklik", 2).alias("gece_ort_sicaklik"), "sicaklik_farki",
                                F.round("gunduz_nem", 2).alias("gunduz_ort_nem"),
                                F.round("gece_nem", 2).alias("gece_ort_nem"), "nem_farki"))
    return model_analizi, yil_sensor_analizi, saatlik_analiz, gece_gunduz_fark


def gorevler(grup):
    """Bu iş grubundaki işlerin aşama ve görev sayıları (atlanan aşamalar hariç)."""
    asama, gorev = 0, 0
    for j in st.getJobIdsForGroup(grup):
        bilgi = st.getJobInfo(j)
        if bilgi is None:
            continue
        for s in bilgi.stageIds:
            si = st.getStageInfo(s)
            if si is not None and si.numTasks > 0 and si.numCompletedTasks > 0:
                asama += 1
                gorev += si.numTasks
    return asama, gorev


def ozet(satirlar):
    metin = json.dumps([r.asDict() for r in satirlar], sort_keys=True, default=str)
    return hashlib.sha256(metin.encode("utf-8")).hexdigest()[:16]


def bir_kosu(etiket):
    model_analizi, yil_sensor_analizi, saatlik_analiz, gece_gunduz_fark = sorgular()
    sonuc = {}
    g1 = f"{etiket}_toplu1"
    sc.setJobGroup(g1, g1)
    t0 = time.perf_counter()
    m, y = model_analizi.collect(), yil_sensor_analizi.collect()
    sonuc["toplu1_s"] = time.perf_counter() - t0
    g2 = f"{etiket}_toplu2"
    sc.setJobGroup(g2, g2)
    t0 = time.perf_counter()
    s, gg = saatlik_analiz.collect(), gece_gunduz_fark.collect()
    sonuc["toplu2_s"] = time.perf_counter() - t0
    sc.setJobGroup("diger", "diger")
    sonuc["toplam_s"] = sonuc["toplu1_s"] + sonuc["toplu2_s"]
    sonuc["toplu1_asama"], sonuc["toplu1_gorev"] = gorevler(g1)
    sonuc["toplu2_asama"], sonuc["toplu2_gorev"] = gorevler(g2)
    sonuc["satir"] = {"model": len(m), "yil": len(y), "saatlik": len(s), "gece_gunduz": len(gg)}
    sonuc["sonuc_ozeti"] = ozet(m + y + s + sorted(gg, key=lambda r: r["bolge"]))
    return sonuc


ortak = {
    "bolum": a.bolum, "tur": a.tur,
    "spark_surumu": spark.version,
    "aqe": spark.conf.get("spark.sql.adaptive.enabled"),
    "varsayilan_paralellik": sc.defaultParallelism,
    "kaynak": TABLO,
}
os.makedirs(os.path.dirname(os.path.abspath(a.cikti)), exist_ok=True)
with open(a.cikti, "a", encoding="utf-8") as f:
    for i in range(a.isinma + 1):
        tur = "isinma" if i < a.isinma else "olcum"
        kayit = dict(ortak, tur_tipi=tur, zaman_utc=datetime.now(timezone.utc).isoformat(),
                     **bir_kosu(f"b{a.bolum}_t{a.tur}_{tur}{i}"))
        f.write(json.dumps(kayit, ensure_ascii=False) + "\n")
        f.flush()
        print(f"SONUC bolum={a.bolum} tur={a.tur} {tur}: toplu1={kayit['toplu1_s']:.2f}s "
              f"toplu2={kayit['toplu2_s']:.2f}s toplam={kayit['toplam_s']:.2f}s "
              f"gorev={kayit['toplu1_gorev']}+{kayit['toplu2_gorev']} ozet={kayit['sonuc_ozeti']}", flush=True)
spark.stop()
