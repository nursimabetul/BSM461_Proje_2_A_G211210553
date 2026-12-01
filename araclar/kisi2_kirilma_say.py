#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Z11 kırılma deneyi K1 — Kafka'da gerçekten ne kaldı? (Kişi 2)

Bir konudaki BÜTÜN mesajları baştan okur ve sayar. Üreticinin "✓ toplam N olay" satırıyla
karşılaştırılınca kayıp (N - teslim edilen) ve çift (aynı mesajın birden fazla görünmesi) ölçülür.
Olayların olay_zamani'nı 10 saniyelik kutulara dağıtır: kayıp varsa hangi zaman aralığında olduğu görünür.

Çalıştırma (araclar kapsayıcısında):
  docker compose exec araclar python araclar/kisi2_kirilma_say.py --konu kirilma_k1a --etiket K1a \
      --uretici-toplam 24000 --cikti kanit/kirilma-deneyi
Çıktı: <cikti>/<etiket>_sayim.json ve <etiket>_zaman_kutulari.csv
"""
import argparse, csv, json, os, sys, time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

KAFKA = os.environ.get("KAFKA", "kafka:29092")
ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--etiket", required=True, help="deney etiketi, ör. K1a")
ap.add_argument("--uretici-toplam", type=int, default=None, help="üreticinin '✓ toplam N olay' satırındaki N")
ap.add_argument("--cikti", default="kanit/kirilma-deneyi")
ap.add_argument("--bekle", type=float, default=15.0, help="bu kadar saniye yeni mesaj gelmezse dur")
a = ap.parse_args()

c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"kisi2-sayim-{a.etiket}-{int(time.time())}",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
meta = c.list_topics(a.konu, timeout=15)
if a.konu not in meta.topics or meta.topics[a.konu].error is not None:
    sys.exit(f"❌ '{a.konu}' konusu yok")
bolumler = sorted(meta.topics[a.konu].partitions)
son_ofset = {}
for b in bolumler:
    dusuk, yuksek = c.get_watermark_offsets(TopicPartition(a.konu, b), timeout=15)
    son_ofset[b] = (dusuk, yuksek)
beklenen = sum(y - d for d, y in son_ofset.values())
c.assign([TopicPartition(a.konu, b, son_ofset[b][0]) for b in bolumler])

sayi, ozler, kutular, bolum_sayi = 0, Counter(), Counter(), Counter()
gecerli, gecerli_ozler = 0, set()


def gecerli_mi(o):
    """is/akis_iskelet.py'deki geçerli olay filtresiyle aynı kural."""
    try:
        datetime.fromisoformat(str(o.get("olay_zamani")).replace("Z", "+00:00"))
    except Exception:
        return False
    for alan in ("sensor_id", "bolge"):
        if not isinstance(o.get(alan), str) or o.get(alan) == "":
            return False
    return all(isinstance(o.get(alan), (int, float)) and not isinstance(o.get(alan), bool)
               for alan in ("sicaklik", "nem", "titresim"))
ilk, son = None, None
son_mesaj = time.time()
while sayi < beklenen and time.time() - son_mesaj < a.bekle:
    m = c.poll(1.0)
    if m is None or m.error():
        continue
    son_mesaj = time.time()
    sayi += 1
    bolum_sayi[m.partition()] += 1
    ozler[m.value()] += 1
    try:
        o = json.loads(m.value())
        if gecerli_mi(o):
            gecerli += 1; gecerli_ozler.add(m.value())
        t = datetime.fromisoformat(o["olay_zamani"].replace("Z", "+00:00"))
        ilk = t if ilk is None or t < ilk else ilk
        son = t if son is None or t > son else son
        kutular[int(t.timestamp()) // 10 * 10] += 1
    except Exception:
        kutular["okunamadi"] += 1
c.close()

cift = sum(v - 1 for v in ozler.values() if v > 1)
sonuc = {
    "etiket": a.etiket, "konu": a.konu, "olcum_zamani_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    "bolum_sayisi": len(bolumler), "ofset_araliklari": {str(b): list(v) for b, v in son_ofset.items()},
    "kafkadaki_mesaj": sayi, "benzersiz_mesaj": len(ozler), "cift_mesaj": cift,
    "gecerli_mesaj": gecerli, "gecerli_benzersiz": len(gecerli_ozler),
    "bolum_basina": {str(k): v for k, v in sorted(bolum_sayi.items())},
    "ilk_olay_zamani": ilk.isoformat() if ilk else None, "son_olay_zamani": son.isoformat() if son else None,
    "uretici_toplam": a.uretici_toplam,
    "kayip": (a.uretici_toplam - len(ozler)) if a.uretici_toplam is not None else None,
    "kayip_yuzde": (100 * (a.uretici_toplam - len(ozler)) / a.uretici_toplam) if a.uretici_toplam else None,
    "not": "kayip = uretici_toplam - benzersiz_mesaj. Deney --tekrar-orani 0 --kirli-orani 0 --gec-orani 0 ile "
           "calistirilmalidir; aksi halde uretici sayaci teslim sayisiyla karsilastirilamaz.",
}
cik = Path(a.cikti); cik.mkdir(parents=True, exist_ok=True)
(cik / f"{a.etiket}_sayim.json").write_text(json.dumps(sonuc, ensure_ascii=False, indent=1), encoding="utf-8")
with open(cik / f"{a.etiket}_zaman_kutulari.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f); w.writerow(["kutu_baslangic_utc", "mesaj"])
    for k in sorted(x for x in kutular if x != "okunamadi"):
        w.writerow([datetime.fromtimestamp(k, timezone.utc).isoformat(timespec="seconds"), kutular[k]])
print(json.dumps({k: sonuc[k] for k in ("etiket", "kafkadaki_mesaj", "benzersiz_mesaj", "cift_mesaj", "gecerli_mesaj",
                                         "uretici_toplam", "kayip", "kayip_yuzde")}, ensure_ascii=False))
