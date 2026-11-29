"""Pano API'sinin toplu/akis baglantisini salt okunur kaydeder.

Calistirma: docker compose exec araclar python araclar/iot_pano_akis_kanit.py
URL Docker agindaki iot-pano servisidir. Pano veya MongoDB'ye yazmaz;
yalnizca kanit/olcumler altinda yerel JSON/CSV olusturur.
"""
import csv
import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen


def fetch(path):
    with urlopen("http://iot-pano:8050" + path, timeout=20) as response:
        if response.status != 200:
            raise RuntimeError("Pano API basarisiz: " + path)
        return json.loads(response.read().decode("utf-8"))


def main():
    health = fetch("/health")
    batch = fetch("/api/toplu")
    stream = fetch("/api/akis")
    if not stream.get("meta"):
        raise RuntimeError("Pano API'sinde aktif akis yok.")
    checks = {"mongo_saglik": health.get("mongo") == "ok",
              "toplu_kaynak_var": batch.get("kaynak_turu") == "toplu" and bool(batch.get("meta", {}).get("kosu_id")),
              "akis_veri_var": stream.get("durum") == "veri_var",
              "guncellenebilir_etiketi": stream["meta"].get("sonuc_turu") == "guncellenebilir",
              "pencere_60_saniye": stream["meta"].get("pencere_saniye") == 60,
              "watermark_30_dakika": stream["meta"].get("watermark_dakika") == 30,
              "yenileme_30_saniye": stream.get("yenileme_saniye") == 30}
    metrics = [("toplu", "kaynak_kayit", batch["meta"]["kaynak_kayit"], "kayit", "1")]
    for name, count_key in [("bolgesel_olay_gecikme", "gecerli_olay_sayisi"),
                            ("bolgesel_sensor_olcumleri", "olay_sayisi")]:
        info = stream["sorgu_ozetleri"][name]
        docs = stream["sonuclar"][name]
        checks[name + "_liste_dolu"] = bool(docs)
        checks[name + "_liste_sayimi"] = len(docs) == info["gosterilen_belge"]
        checks[name + "_akis_kimligi"] = all(d["akis_id"] == stream["meta"]["akis_id"] for d in docs)
        if not info["liste_sinirlandi"]:
            checks[name + "_tum_belgeler"] = len(docs) == info["belge_sayisi"]
            checks[name + "_pencere_toplami"] = sum(d[count_key] for d in docs) == info["pencere_olay_toplami"]
        metrics.extend([(name, "ozet_belge", info["belge_sayisi"], "belge", "1"),
                        (name, "pencere_olay_toplami", info["pencere_olay_toplami"], "olay", "turetilmis")])
    # Iki sorgu ayri mikro-batch'lerde ilerleyebilir. Esitlik sadece bu
    # okuma icin gozlemdir; kalici ortak transaction garantisi degildir.
    same_totals = (stream["sorgu_ozetleri"]["bolgesel_olay_gecikme"]["pencere_olay_toplami"] ==
                   stream["sorgu_ozetleri"]["bolgesel_sensor_olcumleri"]["pencere_olay_toplami"])
    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    folder = Path("/kit/kanit/olcumler")
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / ("iot_pano_akis_kanit_" + run_id + ".json")
    result = {"deney": "iot_pano_akis_baglanti", "kosu": run_id,
              "kontrol_zamani": now.isoformat(), "kontroller": checks,
              "basarili": all(checks.values()), "iki_sorgu_toplami_bu_okumada_ayni": same_totals,
              "metrikler": [{"kapsam": s, "metrik": m, "deger": v, "birim": u, "tekrar": r}
                            for s, m, v, u, r in metrics],
              "api_saglik": health, "toplu_meta": batch["meta"], "api_akis": stream,
              "betik_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              "not": "API'den tek salt-okunur gorunum alindi. Akis sayilari guncellenebilir ve iki sorgu ayri ilerler. Bu betik tarayici cizimini, otomatik yenilemeyi veya uctan uca gecikmeyi olcmez; otomatik guncellemenin kullanici gozlemi pano kullanim notunda ve ekran goruntulerindedir."}
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    with path.with_suffix(".csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["deney", "kapsam", "metrik", "tekrar", "deger", "birim", "kaynak", "aciklama"])
        for scope, metric, value, unit, repeat in metrics:
            writer.writerow(["akis_pano", scope, metric, repeat, value, unit, "olcumler/" + path.name, result["not"]])
    for key, passed in checks.items():
        print(key + ":", "BASARILI" if passed else "BASARISIZ", flush=True)
    print("Akis:", stream["meta"]["akis_id"], flush=True)
    for name, info in stream["sorgu_ozetleri"].items():
        print(name + ":", info["belge_sayisi"], "ozet; olay toplami:", info["pencere_olay_toplami"], flush=True)
    print("Kanit:", path, "ve .csv", flush=True)
    if not all(checks.values()):
        raise RuntimeError("Pano API kontrolunun tum maddeleri gecmedi.")
    print("PANO AKIS BAGLANTI KANITI KAYDEDILDI", flush=True)


if __name__ == "__main__":
    main()
