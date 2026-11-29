"""Akis -> MongoDB baglantisinin salt-okunur kanitini JSON/CSV'ye kaydeder.

Calistirma: docker compose exec araclar python araclar/iot_akis_mongo_kontrol.py
Kaynak Kafka teslim/kayip sayisi bu betikten cikarilmaz. Iki sorgunun
MongoDB sonuc anahtarlari ve pencere sayimlari karsilastirilir.
"""
import csv
import hashlib
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from pymongo import MongoClient
import pymongo

COLLECTIONS = {
    "bolgesel_olay_gecikme": "akis_bolgesel_olay_gecikme",
    "bolgesel_sensor_olcumleri": "akis_bolgesel_sensor_olcumleri",
}


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      default=lambda v: v.isoformat(), allow_nan=False)


def window_key(doc):
    return (doc["pencere_baslangic"], doc["pencere_bitis"], doc["bolge"])


def snapshot(db, stream_id):
    result = {}
    for name, coll in COLLECTIONS.items():
        docs = list(db[coll].find({"akis_id": stream_id}).sort("_id", 1).limit(50001))
        if len(docs) > 50000:
            raise RuntimeError("Kontrol limiti asildi; kismi sonuc kanit olarak kaydedilmedi.")
        result[name] = docs
    return result


def main():
    client = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=10000,
                         socketTimeoutMS=15000, tz_aware=True)
    try:
        client.admin.command("ping")
        db = client["bsm461_iot"]
        active = db.akis_meta.find_one({"_id": "aktif_akis"})
        if not active:
            raise RuntimeError("Aktif akis metaverisi yok.")
        stream_id = active["akis_id"]
        docs_by_name = None
        # Kaynak uretici bitmisken kararlı gorunumu al; hareketli okuma
        # tutarli bir transaction gibi sunulmaz.
        for _ in range(4):
            before = snapshot(db, stream_id)
            time.sleep(1)
            after = snapshot(db, stream_id)
            if before == after:
                docs_by_name = after
                break
        if docs_by_name is None:
            raise RuntimeError("Sonuclar halen degisiyor. Uretici bittikten sonra kontrolu yeniden calistirin.")
        if db.akis_meta.find_one({"_id": "aktif_akis"})["akis_id"] != stream_id:
            raise RuntimeError("Kontrol sirasinda aktif akis degisti.")
        checks = {}
        metrics = []
        samples = {}
        maps = {}
        for name, docs in docs_by_name.items():
            field = "gecerli_olay_sayisi" if name == "bolgesel_olay_gecikme" else "olay_sayisi"
            checks[name + "_dolu"] = len(docs) > 0
            checks[name + "_anahtarlar_tekil"] = len({window_key(d) for d in docs}) == len(docs)
            checks[name + "_alanlar"] = all(
                d.get("sonuc_turu") == "guncellenebilir"
                and isinstance(d.get(field), int) and d[field] >= 0
                and (d["pencere_bitis"] - d["pencere_baslangic"]).total_seconds() == 60
                for d in docs)
            expected_ids = [hashlib.sha256(canonical([
                stream_id, name, d["pencere_baslangic"], d["pencere_bitis"], d["bolge"]
            ]).encode()).hexdigest() for d in docs]
            checks[name + "_kimlikler"] = expected_ids == [d["_id"] for d in docs]
            proof = list(db.akis_yazma_kanit.find({"akis_id": stream_id, "sorgu": name,
                                                 "ikinci_yazma_test_edildi": True}).sort("batch_id", 1))
            checks[name + "_tekrar_yazim_kaniti"] = bool(proof) and all(
                p.get("icerik_dogrulandi") is True and p.get("tekrar_yazim_artisi") == 0
                and p["ilk_yazim_belge"] == p["tekrar_yazim_belge"] for p in proof)
            maps[name] = {window_key(d): d[field] for d in docs}
            metrics.extend([
                (name, "pencere_bolge_belge", len(docs), "belge", "1"),
                (name, "pencere_olay_toplami", sum(d[field] for d in docs), "olay", "turetilmis"),
                (name, "tekrar_yazim_test_edilen_batch", len(proof), "batch", "1"),
                (name, "tekrar_yazim_belge_artisi_toplami", sum(p["tekrar_yazim_artisi"] for p in proof), "belge", "turetilmis"),
            ])
            samples[name] = {"ornekler": docs[:5], "yazma_kanitlari": proof,
                             "tum_sonuc_sha256": hashlib.sha256(canonical(docs).encode()).hexdigest()}
        checks["iki_sorgunun_pencere_anahtarlari_ayni"] = set(maps["bolgesel_olay_gecikme"]) == set(maps["bolgesel_sensor_olcumleri"])
        checks["iki_sorgunun_pencere_sayimlari_ayni"] = maps["bolgesel_olay_gecikme"] == maps["bolgesel_sensor_olcumleri"]
        for key, passed in checks.items():
            metrics.append(("kontrol", key, int(passed), "0_hayir_1_evet", "1"))
        now = datetime.now(timezone.utc)
        run = now.strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
        folder = Path("/kit/kanit/olcumler")
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / ("iot_akis_mongo_kontrol_" + run + ".json")
        result = {"deney": "iot_akis_mongo_kontrol", "kosu": run, "akis_id": stream_id,
                  "kontrol_zamani": now.isoformat(), "mongo_surumu": client.server_info()["version"],
                  "pymongo_surumu": pymongo.version, "aktif_akis": active,
                  "kontroller": checks, "basarili": all(checks.values()),
                  "metrikler": [{"kapsam": s, "metrik": k, "deger": v, "birim": u, "tekrar": r}
                                for s, k, v, u, r in metrics],
                  "kanitlar": samples,
                  "betik_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  "not": "Kaynak duplicate olaylar tekillestirilmedi; arkadasin sorgusuyla ayni semantik. Belgeler bir dakikalik pencere-bolge ozetleridir. Iki salt-okunur gorunum ayni bulundu. Bu, ureticinin tum Kafka mesajlarinin kayipsiz islendiginin veya uc uca exactly-once garantisinin kaniti degildir. Sonuclar watermark oncesi guncellenebilir."}
        path.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=lambda v: v.isoformat()), encoding="utf-8")
        with path.with_suffix(".csv").open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["deney", "kapsam", "metrik", "tekrar", "deger", "birim", "kaynak", "aciklama"])
            for scope, metric, value, unit, repeat in metrics:
                writer.writerow(["akis_mongo", scope, metric, repeat, value, unit,
                                 "olcumler/" + path.name, result["not"]])
        print("Akis:", stream_id, flush=True)
        for name, docs in docs_by_name.items():
            field = "gecerli_olay_sayisi" if name == "bolgesel_olay_gecikme" else "olay_sayisi"
            print(name + ":", len(docs), "ozet belge; pencere olay toplami:", sum(d[field] for d in docs), flush=True)
        for key, passed in checks.items():
            print(key + ":", "BASARILI" if passed else "BASARISIZ", flush=True)
        print("Kanit:", path, "ve .csv", flush=True)
        if not all(checks.values()):
            raise RuntimeError("Kontrollerin tumu gecmedi; JSON kanitini inceleyin.")
        print("AKIS MONGODB KONTROLU TAMAMLANDI", flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()
