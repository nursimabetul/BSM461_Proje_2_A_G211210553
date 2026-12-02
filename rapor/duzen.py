#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Rapor .docx'inin sayfa düzenini sıkılaştırır (derle.sh, pandoc'tan sonra çağırır).

pandoc tablolara ve paragraflara sayfa kesmesi denetimi koymuyor; LibreOffice de bu yüzden
küçük tabloları sayfa sonunda bölüyor, tek satırı yeni sayfaya atıyor, kalın ara başlıkları
sayfanın dibinde yalnız bırakıyor. Bu betik document.xml'e yalnız şunları ekler:

  1. Her tablo satırına <w:cantSplit/>: bir satır iki sayfaya bölünmez.
  2. En çok KUCUK_TABLO satırlı tablolarda son satır dışındaki satırlara "sonrakiyle birlikte
     tut" (keepNext): tablo bölünmeden tek sayfada kalır. Daha uzun tablolarda başlık, ilk veri
     satırı ve sondan ikinci satır: sayfa sonunda en az iki veri satırı kalır, son satır tek
     başına yeni sayfaya düşmez.
  3. Tablo başlıklarına (TableCaption) ve yalnız kalın yazıdan oluşan kısa ara başlıklara
     keepNext: başlık, ardından gelen tablo, liste ya da paragraftan ayrılmaz.

Metne, biçime ve sayılara dokunmaz. Kullanım: python3 duzen.py rapor.docx
"""
import re
import sys
import zipfile
from pathlib import Path

KUCUK_TABLO = 4          # bu kadar ya da daha az satırlı tablo bölünmez
KISA_BASLIK = 60         # bu kadar karakterden kısa, yalnız kalın paragraf ara başlık sayılır

PPR_YOK = re.compile(r"<w:p>(?!<w:pPr>)")


def keep_next(paragraf: str) -> str:
    """Paragrafın pPr'sine <w:keepNext/> ekler (şema sırası: pStyle'dan hemen sonra)."""
    if "<w:keepNext" in paragraf:
        return paragraf
    if paragraf.startswith("<w:p><w:pPr>"):
        m = re.match(r"<w:p><w:pPr>(<w:pStyle [^>]*/>)?", paragraf)
        return paragraf[: m.end()] + "<w:keepNext/>" + paragraf[m.end():]
    if paragraf.startswith("<w:p>"):
        return "<w:p><w:pPr><w:keepNext/></w:pPr>" + paragraf[len("<w:p>"):]
    return paragraf


def paragraflar(xml: str, islev) -> str:
    return re.sub(r"<w:p>.*?</w:p>", lambda m: islev(m.group(0)), xml, flags=re.S)


def satir_bolunmesin(satir: str) -> str:
    if "<w:cantSplit" in satir:
        return satir
    if satir.startswith("<w:tr><w:trPr>"):
        return "<w:tr><w:trPr><w:cantSplit/>" + satir[len("<w:tr><w:trPr>"):]
    return "<w:tr><w:trPr><w:cantSplit/></w:trPr>" + satir[len("<w:tr>"):]


def tablo_duzenle(tablo: str) -> str:
    satirlar = list(re.finditer(r"<w:tr>.*?</w:tr>", tablo, flags=re.S))
    n = len(satirlar)
    if n <= KUCUK_TABLO:
        tut = set(range(n - 1))
    else:
        tut = {0, 1, n - 2}     # başlık + ilk veri satırı birlikte, son iki satır birlikte
    parcalar, son = [], 0
    for i, m in enumerate(satirlar):
        parcalar.append(tablo[son:m.start()])
        satir = satir_bolunmesin(m.group(0))
        if i in tut:
            satir = paragraflar(satir, keep_next)
        parcalar.append(satir)
        son = m.end()
    parcalar.append(tablo[son:])
    return "".join(parcalar)


def ara_baslik_mi(paragraf: str) -> bool:
    if "<w:tbl" in paragraf or "<w:drawing" in paragraf:
        return False
    kosular = re.findall(r"<w:r>.*?</w:r>", paragraf, flags=re.S)
    metin = "".join(re.findall(r"<w:t[^>]*>([^<]*)</w:t>", paragraf)).strip()
    if not kosular or not metin or len(metin) > KISA_BASLIK:
        return False
    return all(("<w:b />" in k or "<w:b/>" in k) for k in kosular if re.search(r"<w:t[^>]*>[^<]*\S", k))


def duzenle(xml: str) -> str:
    # 1–2: tablolar (iç içe tablo yok)
    xml = re.sub(r"<w:tbl>.*?</w:tbl>", lambda m: tablo_duzenle(m.group(0)), xml, flags=re.S)

    # 3: tablo başlıkları ve kısa kalın ara başlıklar (tablo dışındaki paragraflar)
    def baslik(paragraf: str) -> str:
        if 'w:val="TableCaption"' in paragraf or ara_baslik_mi(paragraf):
            return keep_next(paragraf)
        return paragraf

    parcalar = re.split(r"(<w:tbl>.*?</w:tbl>)", xml, flags=re.S)
    return "".join(p if p.startswith("<w:tbl>") else paragraflar(p, baslik) for p in parcalar)


def main(yol: str) -> None:
    dosya = Path(yol)
    gecici = dosya.with_suffix(".duzen.docx")
    with zipfile.ZipFile(dosya) as zin, zipfile.ZipFile(gecici, "w", zipfile.ZIP_DEFLATED) as zout:
        for oge in zin.infolist():
            veri = zin.read(oge.filename)
            if oge.filename == "word/document.xml":
                veri = duzenle(veri.decode("utf-8")).encode("utf-8")
            zout.writestr(oge, veri)
    gecici.replace(dosya)


if __name__ == "__main__":
    main(sys.argv[1])
