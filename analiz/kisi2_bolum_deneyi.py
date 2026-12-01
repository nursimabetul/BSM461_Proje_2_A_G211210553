#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Z5 · bölüm sayısı deneyinin özeti (Kişi 2).

Girdi : kanit/bolum-deneyi/K5_<zaman>/kosular.jsonl   (is/kisi2_bolum_deneyi.py çıktısı)
Çıktı : aynı klasörde K5_ozet.json; kanit/olcumler.csv'ye deney=bolum satırları (önceki deney=bolum satırları silinip yeniden yazılır)
Kullanım: python3 analiz/kisi2_bolum_deneyi.py kanit/bolum-deneyi/K5_20261201T202415
"""
import csv, json, statistics, sys
from pathlib import Path

klasor = Path(sys.argv[1])
kosular = [json.loads(s) for s in (klasor / "kosular.jsonl").read_text(encoding="utf-8").splitlines() if s.strip()]
olcum = [k for k in kosular if k["tur_tipi"] == "olcum"]
ozetler = {k["sonuc_ozeti"] for k in kosular}
assert len(ozetler) == 1, f"ayarlar farklı sonuç verdi: {ozetler}"

ozet = {"klasor": str(klasor), "ortam": (klasor / "ortam.txt").read_text(encoding="utf-8").strip(),
        "sonuc_ozeti_tek": ozetler.pop(), "ayarlar": {}}
for b in sorted({k["bolum"] for k in olcum}):
    ks = sorted((k for k in olcum if k["bolum"] == b), key=lambda k: k["tur"])
    t = [k["toplam_s"] for k in ks]
    ozet["ayarlar"][str(b)] = {
        "toplam_s": t, "toplu1_s": [k["toplu1_s"] for k in ks], "toplu2_s": [k["toplu2_s"] for k in ks],
        "en_iyi_s": min(t), "ortanca_s": statistics.median(t), "ortalama_s": statistics.mean(t),
        "isinma_toplam_s": [k["toplam_s"] for k in kosular if k["bolum"] == b and k["tur_tipi"] == "isinma"],
        "gorev": sorted({(k["toplu1_gorev"], k["toplu2_gorev"]) for k in ks}),
        "aqe": sorted({k["aqe"] for k in ks}),
    }
(klasor / "K5_ozet.json").write_text(json.dumps(ozet, ensure_ascii=False, indent=2), encoding="utf-8")

KAYNAK = f"bolum-deneyi/{klasor.name}/kosular.jsonl"
yol = Path("kanit/olcumler.csv")
with yol.open(encoding="utf-8-sig", newline="") as f:
    satirlar = list(csv.reader(f))
baslik, eski = satirlar[0], [s for s in satirlar[1:] if s and s[0] != "bolum"]
yeni = []
for b, a in ozet["ayarlar"].items():
    kap = f"shuffle_partitions={b}"
    acik = "toplu_is.py iki toplu sorusu (collect); yeni JVM; 1 isinma + 1 olcum/tur; 3 tur donusumlu sira; MacBook Air M2"
    for i, (t1, t2, t) in enumerate(zip(a["toplu1_s"], a["toplu2_s"], a["toplam_s"]), 1):
        yeni += [["bolum", kap, "toplu1_s", i, f"{t1:.3f}", "s", KAYNAK, acik],
                 ["bolum", kap, "toplu2_s", i, f"{t2:.3f}", "s", KAYNAK, acik],
                 ["bolum", kap, "toplam_s", i, f"{t:.3f}", "s", KAYNAK, acik]]
    yeni += [["bolum", kap, "en_iyi_toplam_s", "", f"{a['en_iyi_s']:.3f}", "s", KAYNAK, "3 olcum turunun en iyisi"],
             ["bolum", kap, "ortanca_toplam_s", "", f"{a['ortanca_s']:.3f}", "s", KAYNAK, "3 olcum turunun ortancasi"],
             ["bolum", kap, "gorev_toplu1", "", a["gorev"][0][0], "gorev", KAYNAK, "statusTracker; atlanan asamalar haric"],
             ["bolum", kap, "gorev_toplu2", "", a["gorev"][0][1], "gorev", KAYNAK, "statusTracker; atlanan asamalar haric"]]
with yol.open("w", encoding="utf-8-sig", newline="") as f:
    csv.writer(f, lineterminator="\n").writerows([baslik] + eski + yeni)
print(json.dumps(ozet["ayarlar"], ensure_ascii=False, indent=1))
print(f"olcumler.csv: {len(yeni)} bolum satiri yazildi")
