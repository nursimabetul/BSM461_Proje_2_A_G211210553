#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Z11 K1 deneyi — sonuçları ölçüm tablosuna yazar ve zaman çizelgesi grafiğini çizer (Kişi 2).

Girdi : kanit/kirilma-deneyi/{olaylar.log, K1a/K1b/K1c_sayim.json, K1a/K1b_zaman_kutulari.csv}
Çıktı : kanit/grafikler/kisi2_k1_kafka_kesinti.png
        kanit/kirilma-deneyi/K1_ozet.json
        kanit/olcumler.csv  ('kirilma' satırları; varsa yenilenir)
Çalıştırma: python3 analiz/kisi2_kirilma_k1.py
"""
import csv, json, re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib import font_manager

KOK = Path(__file__).resolve().parent.parent
D = KOK / "kanit" / "kirilma-deneyi"
TR = timezone(timedelta(hours=3))


def oku_olaylar():
    ev = {}
    for satir in (D / "olaylar.log").read_text(encoding="utf-8").splitlines():
        m = re.match(r"(\S+Z) \| (K1[abc]) (KAFKA STOP|KAFKA START|KAFKA RESTART|kafka healthy|uretici basladi|uretici bitti)", satir)
        if m:
            ev[(m.group(2), m.group(3))] = datetime.fromisoformat(m.group(1).replace("Z", "+00:00"))
    return ev


def kutular(et):
    with open(D / f"{et}_zaman_kutulari.csv", encoding="utf-8") as f:
        return [(datetime.fromisoformat(r["kutu_baslangic_utc"]), int(r["mesaj"])) for r in csv.DictReader(f)]


ev = oku_olaylar()
say = {e: json.loads((D / f"{e}_sayim.json").read_text(encoding="utf-8")) for e in ("K1a", "K1b", "K1c")}
kb = kutular("K1b")

# K1b: olay zamanında boşluk (ardışık iki kutu arasında 10 s'den büyük atlama)
bosluk = None
for (t1, _), (t2, _) in zip(kb, kb[1:]):
    if (t2 - t1).total_seconds() > 10:
        bosluk = (t1 + timedelta(seconds=10), t2)
sure_b = (ev[("K1b", "uretici bitti")] - ev[("K1b", "uretici basladi")]).total_seconds()
hiz_b = say["K1b"]["uretici_toplam"] / sure_b
ozet = {
    "K1a": {"kesinti_s": (ev[("K1a", "KAFKA START")] - ev[("K1a", "KAFKA STOP")]).total_seconds(),
            "uretilen": say["K1a"]["uretici_toplam"], "kafkada": say["K1a"]["benzersiz_mesaj"],
            "kayip": say["K1a"]["kayip"], "cift": say["K1a"]["cift_mesaj"]},
    "K1c": {"yeniden_baslatma_sonrasi": say["K1c"]["benzersiz_mesaj"], "once": say["K1a"]["benzersiz_mesaj"]},
    "K1b": {"kesinti_s": (ev[("K1b", "KAFKA START")] - ev[("K1b", "KAFKA STOP")]).total_seconds(),
            "kafka_yeniden_hazir": ev[("K1b", "kafka healthy")].isoformat(),
            "uretilen": say["K1b"]["uretici_toplam"], "kafkada": say["K1b"]["benzersiz_mesaj"],
            "kayip": say["K1b"]["kayip"], "kayip_yuzde": say["K1b"]["kayip_yuzde"], "cift": say["K1b"]["cift_mesaj"],
            "olay_zamani_boslugu_utc": [bosluk[0].isoformat(), bosluk[1].isoformat()] if bosluk else None,
            "bosluk_s_10s_cozunurluk": (bosluk[1] - bosluk[0]).total_seconds() if bosluk else None,
            "ortalama_uretim_hizi_olay_s": hiz_b,
            "kayip_karsiligi_s": say["K1b"]["kayip"] / hiz_b,
            "beklenen_kayip_suresi_s": "(Kafka yeniden hazır − 300 s) − Kafka durdurma",
            "beklenen_kayip_suresi_deger_s": ((ev[("K1b", "kafka healthy")] - timedelta(seconds=300)) - ev[("K1b", "KAFKA STOP")]).total_seconds()},
    "not": "Boşluk 10 s'lik kutularla bulunur; sınırlar ±10 s. 300 s = librdkafka message.timeout.ms varsayılanı "
           "(üretici yapılandırmasında değiştirilmedi: araclar/uretici.py). Kafka'nın yeniden hazır olduğu an olarak "
           "'healthy' kaydı alındı; üreticinin gerçek yeniden bağlanma anı START ile healthy arasındadır.",
}
(D / "K1_ozet.json").write_text(json.dumps(ozet, ensure_ascii=False, indent=1), encoding="utf-8")

# ── K1d: akış işi açıkken 60 s kesinti (konsol çıktısından) ────────────────────
def k1d_oku():
    yol = D / "K1d_akis.log"
    if not yol.exists():
        return None
    batch, tablo, son, gecik = None, None, {}, []
    for l in yol.read_text(encoding="utf-8").splitlines():
        m = re.match(r"Batch: (\d+)", l)
        if m:
            batch = int(m.group(1)); continue
        if "gecerli_olay_sayisi" in l:
            tablo = "gecikme"; continue
        if "ortalama_sicaklik" in l:
            tablo = "olcum"; continue
        m = re.search(r"falling behind\. The trigger interval is (\d+) milliseconds, but spent (\d+) milliseconds", l)
        if m:
            gecik.append(int(m.group(2)))
        m = re.match(r"\|(\S+ \S+)\s*\|(\S+)\s*\|([^|]+?)\s*\|(\d+)\s*\|([\d.]+)\s*\|$", l)
        if m and tablo == "gecikme":       # update kipi: her pencere-bölge için son satır geçerli
            son.setdefault(m.group(1), {})[m.group(3)] = (int(m.group(4)), float(m.group(5)))
    pencereler = []
    for p_ in sorted(son):
        v = son[p_]; n = sum(x[0] for x in v.values())
        pencereler.append({"pencere": p_, "olay": n, "ort_gecikme_s": sum(x[0] * x[1] for x in v.values()) / n})
    uret = int(re.search(r"toplam ([\d.]+) olay", (D / "K1d_uretici.log").read_text(encoding="utf-8")).group(1).replace(".", ""))
    olay_log = (D / "olaylar_K1d.log").read_text(encoding="utf-8")
    return {"uretici_toplam": uret, "akis_sayilan": sum(x["olay"] for x in pencereler),
            "kayip": uret - sum(x["olay"] for x in pencereler), "pencereler": pencereler,
            "en_uzun_mikrotoplu_ms": max(gecik) if gecik else None, "tetikleyici_ms": 10000,
            "akis_isi_son_durum": "hala calisiyor" if "son durum: hala calisiyor" in olay_log else "durmus"}


k1d = k1d_oku()
if k1d:
    ozet["K1d"] = k1d
    (D / "K1_ozet.json").write_text(json.dumps(ozet, ensure_ascii=False, indent=1), encoding="utf-8")

# ── ölçüm tablosu ─────────────────────────────────────────────────────────────
yeni = []
for e, sayim in (("K1a", "olcumler/../kirilma-deneyi/K1a_sayim.json"), ("K1b", "kirilma-deneyi/K1b_sayim.json"), ("K1c", "kirilma-deneyi/K1c_sayim.json")):
    s = say[e]; k = f"kirilma-deneyi/{e}_sayim.json"
    aciklama = {"K1a": "Kafka 60 s durduruldu; uretici 100 olay/s x 240 s; acks=all idempotent",
                "K1b": "Kafka 420 s durduruldu; uretici 100 olay/s x 600 s; acks=all idempotent",
                "K1c": "K1a konusu Kafka yeniden baslatildiktan sonra tekrar sayildi (tek broker, tek kopya)"}[e]
    yeni += [["kirilma", e, "uretici_sayaci", 1, s["uretici_toplam"], "olay", k, aciklama],
             ["kirilma", e, "kafkadaki_benzersiz_mesaj", 1, s["benzersiz_mesaj"], "mesaj", k, aciklama],
             ["kirilma", e, "cift_mesaj", 1, s["cift_mesaj"], "mesaj", k, aciklama],
             ["kirilma", e, "kayip", 1, s["kayip"], "olay", k, "uretici_sayaci - kafkadaki_benzersiz_mesaj"],
             ["kirilma", e, "kayip_yuzde", 1, s["kayip_yuzde"], "yuzde", k, "kayip / uretici_sayaci"]]
yeni += [["kirilma", "K1a", "kafka_kesinti_suresi", 1, ozet["K1a"]["kesinti_s"], "saniye", "kirilma-deneyi/olaylar.log", "KAFKA STOP -> KAFKA START"],
         ["kirilma", "K1b", "kafka_kesinti_suresi", 1, ozet["K1b"]["kesinti_s"], "saniye", "kirilma-deneyi/olaylar.log", "KAFKA STOP -> KAFKA START"],
         ["kirilma", "K1b", "olay_zamani_boslugu", 1, ozet["K1b"]["bosluk_s_10s_cozunurluk"], "saniye", "kirilma-deneyi/K1b_zaman_kutulari.csv", "10 s kutu cozunurlugu"],
         ["kirilma", "K1b", "kaybin_uretim_suresi_karsiligi", 1, ozet["K1b"]["kayip_karsiligi_s"], "saniye", "kirilma-deneyi/K1_ozet.json", "kayip / ortalama uretim hizi"]]
if k1d:
    k = "kirilma-deneyi/K1d_akis.log"
    yeni += [["kirilma", "K1d", "uretici_sayaci", 1, k1d["uretici_toplam"], "olay", "kirilma-deneyi/K1d_uretici.log", "Kafka 60 s durduruldu; akis isi acik"],
             ["kirilma", "K1d", "akis_isinin_saydigi_olay", 1, k1d["akis_sayilan"], "olay", k, "Bolgesel_Olay_Gecikme sorgusu, pencere-bolge son satirlari toplami (update kipi)"],
             ["kirilma", "K1d", "kayip", 1, k1d["kayip"], "olay", k, "uretici_sayaci - akis_isinin_saydigi_olay"],
             ["kirilma", "K1d", "en_uzun_mikrotoplu_suresi", 1, k1d["en_uzun_mikrotoplu_ms"], "ms", k, "ProcessingTimeExecutor 'falling behind' uyarisi; tetikleyici 10000 ms"]]
    yeni += [["kirilma", "K1d", f"pencere_{x['pencere'][11:16]}_ort_gecikme", 1, round(x["ort_gecikme_s"], 2), "saniye", k,
              f"{x['olay']} olay; olay zamani ile isleme zamani farki"] for x in k1d["pencereler"]]
yol = KOK / "kanit" / "olcumler.csv"
with open(yol, encoding="utf-8-sig", newline="") as f:
    eski = list(csv.reader(f))
govde = [r for r in eski[1:] if r and r[0] != "kirilma"]
with open(yol, "w", encoding="utf-8-sig", newline="") as f:
    w = csv.writer(f, lineterminator="\n"); w.writerow(eski[0]); w.writerows(govde); w.writerows(yeni)

# ── grafik ────────────────────────────────────────────────────────────────────
YAZI = "Inter" if any("Inter" in x.name for x in font_manager.fontManager.ttflist) else "DejaVu Sans"
plt.rcParams.update({"font.family": YAZI, "font.size": 9.5, "axes.spines.top": False, "axes.spines.right": False})
MUR, IK, TEAL, BORDO, GRI = "#1f2328", "#5b6470", "#0f6e6e", "#8a2d3b", "#d0d4da"
fig, eks = plt.subplots(2, 1, figsize=(10, 5.6), dpi=200, gridspec_kw={"height_ratios": [1, 1.25], "hspace": 0.75})
for ax, e, baslik in [(eks[0], "K1a", "K1a · Kafka 60 s kapalı → kayıp 0"),
                      (eks[1], "K1b", "K1b · Kafka 420 s kapalı → 13.097 olay (%22,4) sessizce kayboldu")]:
    k = kutular(e)
    ax.bar([t + timedelta(seconds=5) for t, _ in k], [n for _, n in k], width=timedelta(seconds=9), color=TEAL, lw=0)
    dur, bas = ev[(e, "KAFKA STOP")], ev[(e, "KAFKA START")]
    ax.axvspan(dur, bas, color=BORDO, alpha=0.08, lw=0)
    ax.text(dur + (bas - dur) / 2, 1290, "Kafka kapalı", ha="center", fontsize=8.5, color=BORDO)
    if e == "K1b" and bosluk:
        ax.axvspan(bosluk[0], bosluk[1], ymax=0.84, facecolor=BORDO, alpha=0.18, lw=0, hatch="////", edgecolor=BORDO)
        ax.text(bosluk[0] + (bosluk[1] - bosluk[0]) / 2, 520, "Kafka'ya hiç\nulaşmayan\nolaylar", ha="center", va="center",
                fontsize=8.5, color=BORDO, fontweight="semibold", linespacing=1.2,
                bbox=dict(boxstyle="round,pad=0.3", fc="white", ec="none", alpha=0.9))
        hz = ev[("K1b", "kafka healthy")]
        ax.annotate("", xy=(hz, 1120), xytext=(hz - timedelta(seconds=300), 1120),
                    arrowprops=dict(arrowstyle="<->", color=IK, lw=0.8))
        ax.text(hz - timedelta(seconds=150), 1140, "300 s = üreticinin teslim zaman aşımı", ha="center", fontsize=8, color=IK)
    ax.set_ylim(0, 1400); ax.set_ylabel("olay / 10 s", color=IK)
    ax.set_title(baslik, loc="left", fontsize=10.5, color=MUR, fontweight="semibold")
    ax.xaxis.set_major_locator(mdates.MinuteLocator(tz=TR))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M", tz=TR))
    ax.tick_params(colors=IK); ax.grid(axis="y", color=GRI, lw=0.5); ax.set_axisbelow(True)
fig.text(0.01, 0.975, "Kafka durunca üretici hata vermiyor; uzun kesintide olaylar sessizce kayboluyor", fontsize=12.5,
         fontweight="semibold", color=MUR)
fig.text(0.01, 0.935, "Kafka'ya ulaşan olayların olay zamanına göre dağılımı (10 s'lik kutular) · acks=all, idempotent üretici · "
                      "30 Kasım 2026, MacBook Air M2", fontsize=8.5, color=IK)
fig.text(0.01, 0.01, "Kaynak: kanit/kirilma-deneyi/ (K1a/K1b sayım ve zaman kutuları, olaylar.log) · saat: İstanbul (UTC+3)",
         fontsize=7.5, color=IK)
fig.subplots_adjust(left=0.07, right=0.98, top=0.86, bottom=0.08)
(KOK / "kanit/grafikler").mkdir(exist_ok=True)
fig.savefig(KOK / "kanit/grafikler/kisi2_k1_kafka_kesinti.png")
print(json.dumps(ozet, ensure_ascii=False, indent=1))
