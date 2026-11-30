#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Z0 — omurga şemasının SON hâli (Adım 15, Kişi 2). graphviz 'dot' gerekir.

Çıktı: kanit/mimari/omurga_son.dot / .svg / .png (yatay, sunum) ve omurga_son_dikey.png (rapor, A4)
Sürümler: docker-compose.yml, spark-defaults.conf, araclar/iot_akis_mongo_gereksinimler.txt.
"""
import shutil, subprocess
from pathlib import Path
from matplotlib import font_manager

KOK = Path(__file__).resolve().parent.parent
MIM = KOK / "kanit" / "mimari"; MIM.mkdir(parents=True, exist_ok=True)
F = "Inter" if any("Inter" in f.name for f in font_manager.fontManager.ttflist) else "DejaVu Sans"

DOT = r'''digraph omurga {
  graph [rankdir=%(yon)s, splines=spline, nodesep=0.42, ranksep=0.5, pad=0.25, bgcolor="white", fontname="%(f)s",
         labelloc=t, labeljust=l,
         label=<<FONT POINT-SIZE="15"><B>Omurga şeması — son hâl (Adım 15)</B></FONT><BR/><FONT POINT-SIZE="10" COLOR="#5b6470">G211210553 · Şablon 3 IoT · kitte çalışan sürümler · harfler garanti tablosundaki oklardır</FONT><BR/> >];
  node  [shape=box, style="rounded,filled", fontname="%(f)s", fontsize=10, color="#c9ced6", fillcolor="#ffffff", penwidth=1.1, margin="0.16,0.08"];
  edge  [fontname="%(f)s", fontsize=9, color="#7a838f", fontcolor="#3c434c", arrowsize=0.7, penwidth=1.1];

  kaynak [label=<<B>① Olay kaynağı</B><BR/><FONT POINT-SIZE="9">200 sensör · 60.000 ölçüm/s (kart)<BR/>kitte: araclar/uretici.py</FONT>>, fillcolor="#eef6f6", color="#0f6e6e"];
  toplama [label=<<B>② Toplama</B><BR/><FONT POINT-SIZE="9">Kafka üreticisi (librdkafka)<BR/>acks=all · idempotent<BR/>teslim zaman aşımı 300 s</FONT>>];
  kuyruk [label=<<B>③ Günlük / Kuyruk</B><BR/><FONT POINT-SIZE="9">Apache Kafka 4.0.0 (KRaft, 1 broker)<BR/>konu sensorler · 3 bölüm · RF=1<BR/>anahtar sensor_id</FONT>>];
  akis [label=<<B>④ Akış işleme</B><BR/><FONT POINT-SIZE="9">Spark 3.5.3 Structured Streaming<BR/>1 dk pencere · watermark 30 dk<BR/>tetikleme 10 s · checkpoint S3</FONT>>];
  ham [label=<<B>⑤ Ham depolama</B><BR/><FONT POINT-SIZE="9">SeaweedFS 4.48 (S3 uyumlu)<BR/>s3://ham/iot/tarih=…/ JSON Lines<BR/>işlenmiş: Parquet-zstd</FONT>>, fillcolor="#eef6f6", color="#0f6e6e"];
  toplu [label=<<B>⑥ Toplu işleme</B><BR/><FONT POINT-SIZE="9">Spark 3.5.3 (yerel) · Delta Lake 3.2.1<BR/>temizle → broadcast join → topla<BR/>temiz + karantina Delta tabloları</FONT>>, fillcolor="#eef6f6", color="#0f6e6e"];
  servis [label=<<B>⑦ Servis deposu</B><BR/><FONT POINT-SIZE="9">MongoDB 7.0 (tek sunucu) · PyMongo 4.10.1<BR/>özet koleksiyonları · deterministik _id upsert<BR/>kart: p99 ≤ 50 ms</FONT>>];
  sunum [label=<<B>⑧ Sunum</B><BR/><FONT POINT-SIZE="9">IoT panosu (Python http.server, :8050)<BR/>MongoDB'yi 30 s'de bir okur<BR/>toplu + akış görünümü</FONT>>];
  boyut [label=<<FONT POINT-SIZE="9"><B>Boyut tablosu</B><BR/>s3://ham/boyut/iot/sensorler.csv · 200 satır</FONT>>, shape=note, fillcolor="#fafbfc"];

  kaynak -> toplama [label="  A  "];
  toplama -> kuyruk [label="  B  "];
  kuyruk -> akis [label="  C  "];
  akis -> servis [label="  D  "];
  servis -> sunum [label="  E  "];
  toplama -> ham [label="  F  "];
  ham -> toplu [label="  G  "];
  boyut -> toplu [style=dotted, arrowhead=none];
  toplu -> servis [label="  H  "];
  akis -> ham [label="  I  ", style=dashed];
  {rank=same; kuyruk; ham}
  {rank=same; akis; toplu}
}
'''
for ad, yon, dpi in [("omurga_son", "LR", 220), ("omurga_son_dikey", "TB", 220)]:
    yol = MIM / f"{ad}.dot"
    yol.write_text(DOT % {"f": F, "yon": yon}, encoding="utf-8")
    if shutil.which("dot"):
        subprocess.run(["dot", "-Tpng", f"-Gdpi={dpi}", "-o", str(MIM / f"{ad}.png"), str(yol)], check=True)
        if yon == "LR":
            subprocess.run(["dot", "-Tsvg", "-o", str(MIM / f"{ad}.svg"), str(yol)], check=True)
print("yazıldı:", sorted(p.name for p in MIM.glob("omurga_son*")))
