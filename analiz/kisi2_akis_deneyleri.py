#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Z8 akış deneyleri (Adım 11.4–11.5) — özet, ölçüm satırları ve grafik (Kişi 2).

Girdi : kanit/akis-deneyi/<W15|W30|R>_<koşu>/ (k2_akis_deneyleri.sh çıktısı)
Çıktı : kanit/akis-deneyi/K2_ozet.json · kanit/grafikler/kisi2_watermark_deneyi.png · kanit/olcumler.csv ('akis' satırları)
"""
import csv, glob, json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager

KOK = Path(__file__).resolve().parent.parent
A = KOK / "kanit" / "akis-deneyi"


def son_klasor(onek):
    return sorted(A.glob(f"{onek}_2*"))[-1]


ozet, yeni = {"watermark": {}}, []
for oran in ("15", "30"):
    d = son_klasor(f"W{oran}")
    s = json.loads((d / f"W{oran}_sayim.json").read_text(encoding="utf-8"))
    kay = f"akis-deneyi/{d.name}"
    sonuc = {"uretici_sayaci": s["uretici_toplam"], "kafkadaki_mesaj": s["kafkadaki_mesaj"], "cift_mesaj": s["cift_mesaj"],
             "gecerli_mesaj": s["gecerli_mesaj"], "gecerli_benzersiz": s["gecerli_benzersiz"],
             "kirli_mesaj": s["kafkadaki_mesaj"] - s["gecerli_mesaj"], "watermark": {}}
    for f in sorted(d.glob("wm*_toplular.jsonl")):
        son = {}
        for satir in f.read_text(encoding="utf-8").splitlines():
            for g in json.loads(satir)["guncellenen"]:
                son[g["pencere"]] = g["sayi"]                    # update kipi: pencerenin son değeri nihaidir
        dk = int(f.name[2:4]); sayilan = sum(son.values())
        sonuc["watermark"][dk] = {"sayilan": sayilan, "disarida": s["gecerli_mesaj"] - sayilan,
                                  "disarida_yuzde": 100 * (s["gecerli_mesaj"] - sayilan) / s["gecerli_mesaj"], "pencere": len(son)}
        yeni += [["akis", f"watermark_gec{oran}", f"wm{dk:02d}_sayilan", 1, sayilan, "olay", f"{kay}/{f.name}", "pencerelerin son (nihai) degerlerinin toplami"],
                 ["akis", f"watermark_gec{oran}", f"wm{dk:02d}_disarida_kalan", 1, s["gecerli_mesaj"] - sayilan, "olay", f"{kay}/{f.name}", "gecerli_mesaj - sayilan"],
                 ["akis", f"watermark_gec{oran}", f"wm{dk:02d}_disarida_yuzde", 1, round(sonuc["watermark"][dk]["disarida_yuzde"], 3), "yuzde", f"{kay}/{f.name}", ""]]
    yeni += [["akis", f"watermark_gec{oran}", "uretici_sayaci", 1, s["uretici_toplam"], "olay", f"{kay}/uretici.log", f"100 olay/s x 300 s, --gec-orani 0.{oran}"],
             ["akis", f"watermark_gec{oran}", "kafkadaki_mesaj", 1, s["kafkadaki_mesaj"], "mesaj", f"{kay}/W{oran}_sayim.json", "tekrarlar dahil"],
             ["akis", f"watermark_gec{oran}", "gecerli_mesaj", 1, s["gecerli_mesaj"], "mesaj", f"{kay}/W{oran}_sayim.json", "akis isinin gecerlilik kurali; tekrarlar dahil"],
             ["akis", f"watermark_gec{oran}", "gecerli_benzersiz", 1, s["gecerli_benzersiz"], "olay", f"{kay}/W{oran}_sayim.json", "tekrarlar haric"],
             ["akis", f"watermark_gec{oran}", "tekrarin_sayima_etkisi", 1, s["gecerli_mesaj"] - s["gecerli_benzersiz"], "olay", f"{kay}/W{oran}_sayim.json",
              "akis isi tekillestirmedigi icin fazladan sayilan"]]
    ozet["watermark"][f"gec_orani_0.{oran}"] = sonuc

d = son_klasor("R")
r = json.loads((d / "R_dogrulama.json").read_text(encoding="utf-8"))
rs = json.loads((d / "R_sayim.json").read_text(encoding="utf-8"))
ozet["restart"] = {**r, "uretici_sayaci": rs["uretici_toplam"]}
kay = f"akis-deneyi/{d.name}/R_dogrulama.json"
yeni += [["akis", "restart", m, 1, r[k], b, kay, a] for m, k, b, a in [
    ("kafka_mesaj", "kafka_mesaj", "mesaj", "Spark kapsayicisi is calisirken zorla yeniden baslatildi"),
    ("s3_satir", "s3_satir_metadata_ile", "satir", "_spark_metadata ile okunan"),
    ("eksik", "eksik_kafkada_var_s3te_yok", "mesaj", "Kafka'da olup S3'te olmayan (bolum, ofset)"),
    ("cift", "cift_ayni_ofset", "satir", "ayni (bolum, ofset) birden fazla"),
    ("klasordeki_tum_dosyalarin_satiri", "klasordeki_tum_dosyalarin_satiri", "satir", "metadata yok sayilarak tum parquet dosyalari")]]
(A / "K2_ozet.json").write_text(json.dumps(ozet, ensure_ascii=False, indent=1), encoding="utf-8")

yol = KOK / "kanit" / "olcumler.csv"
with open(yol, encoding="utf-8-sig", newline="") as f:
    eski = list(csv.reader(f))
with open(yol, "w", encoding="utf-8-sig", newline="") as f:
    w = csv.writer(f, lineterminator="\n"); w.writerow(eski[0])
    w.writerows([x for x in eski[1:] if x and x[0] != "akis"]); w.writerows(yeni)

# ── grafik: watermark süresi × dışarıda kalan oran ────────────────────────────
YAZI = "Inter" if any("Inter" in x.name for x in font_manager.fontManager.ttflist) else "DejaVu Sans"
plt.rcParams.update({"font.family": YAZI, "font.size": 9.5, "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False})
MUR, IK, RENK = "#1f2328", "#5b6470", {"15": "#0f6e6e", "30": "#c46a1a"}
fig, ax = plt.subplots(figsize=(9, 4.4), dpi=200)
dk = [5, 10, 20, 30]; gen = 0.36
for i, oran in enumerate(("15", "30")):
    w_ = ozet["watermark"][f"gec_orani_0.{oran}"]["watermark"]
    ys = [w_[k]["disarida_yuzde"] for k in dk]
    xs = [j + (i - 0.5) * gen for j in range(len(dk))]
    ax.bar(xs, ys, width=gen * 0.92, color=RENK[oran], label=f"geç oranı 0,{oran}" + (" (senaryo kartı)" if oran == "15" else ""))
    for x, y, k in zip(xs, ys, dk):
        ax.text(x, y + 0.5 if y > 0 else 2.0, f"%{y:.1f}".replace(".", ",") if y > 0 else "0", ha="center", fontsize=8.5, color=RENK[oran], fontweight="semibold")
ax.axhline(1, color="#8a2d3b", lw=0.9, ls=(0, (4, 3)))
ax.text(-0.45, 1.5, "kart: kayıp ≤ %1", ha="left", fontsize=8, color="#8a2d3b")
ax.set_xticks(range(len(dk))); ax.set_xticklabels([f"{k} dk" for k in dk])
ax.set_xlabel("watermark süresi", color=IK); ax.set_ylabel("sayıma girmeyen geçerli olay (%)", color=IK)
ax.tick_params(colors=IK, length=0); ax.grid(axis="y", color="#e3e6ea", lw=0.6); ax.set_axisbelow(True)
ax.legend(frameon=False, loc="upper right")
fig.text(0.01, 0.965, "Geç veri en fazla 30 dk gecikiyor: yalnız 30 dk'lık watermark hiçbir olayı kaçırmıyor", fontsize=12, fontweight="semibold", color=MUR)
fig.text(0.01, 0.915, "Aynı akış dört watermark süresiyle aynı anda sayıldı · 100 olay/s × 300 s · 1 dk pencere · 1 Aralık 2026, MacBook Air M2",
         fontsize=8.5, color=IK)
fig.text(0.01, 0.01, "Kaynak: kanit/akis-deneyi/ (wm*_toplular.jsonl, W*_sayim.json) · doğru sayı: konudaki geçerli mesajlar", fontsize=7.5, color=IK)
fig.subplots_adjust(left=0.08, right=0.98, top=0.83, bottom=0.15)
fig.savefig(KOK / "kanit/grafikler/kisi2_watermark_deneyi.png")
print(json.dumps(ozet, ensure_ascii=False, indent=1)[:1500])
