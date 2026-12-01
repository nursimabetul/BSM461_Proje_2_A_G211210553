#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Rapor için Word stil şablonunu (rapor/sablon.docx) pandoc'un varsayılanından üretir.

Yönerge §6 biçimi: gövde ≥ 11 pt; şekil ve tablo başlıkları; A4. Yazı tipi Calibri (Word'de her yerde var).
Çalıştırma: python3 rapor/sablon_olustur.py   (pandoc gerekir)
"""
import re, subprocess, tempfile, zipfile
from pathlib import Path

BURASI = Path(__file__).resolve().parent
YAZI, MUREKKEP, VURGU, IKINCIL = "Calibri", "1F2328", "0F6E6E", "5B6470"

ham = subprocess.run(["pandoc", "--print-default-data-file", "reference.docx"], capture_output=True, check=True).stdout
tmp = Path(tempfile.mkdtemp()); (tmp / "ref.docx").write_bytes(ham)
z = zipfile.ZipFile(tmp / "ref.docx")
dosyalar = {n: z.read(n) for n in z.namelist()}
st = dosyalar["word/styles.xml"].decode("utf-8")


def stil(sid, ppr, rpr):
    global st
    m = re.search(rf'(<w:style [^>]*w:styleId="{sid}".*?</w:style>)', st, re.S)
    eski = m.group(1)
    yeni = re.sub(r"<w:pPr>.*?</w:pPr>|<w:pPr/>", "", eski, flags=re.S)
    yeni = re.sub(r"<w:rPr>.*?</w:rPr>|<w:rPr/>", "", yeni, flags=re.S)
    yeni = yeni.replace("</w:style>", f"<w:pPr>{ppr}</w:pPr><w:rPr>{rpr}</w:rPr></w:style>")
    st = st.replace(eski, yeni)


def font(boy, renk=MUREKKEP, kalin=False, italik=False):
    return (f'<w:rFonts w:ascii="{YAZI}" w:hAnsi="{YAZI}" w:eastAsia="{YAZI}" w:cs="{YAZI}"/>'
            + ("<w:b/><w:bCs/>" if kalin else "") + ("<w:i/><w:iCs/>" if italik else "")
            + f'<w:color w:val="{renk}"/><w:sz w:val="{boy * 2}"/><w:szCs w:val="{boy * 2}"/><w:lang w:val="tr-TR"/>')


# belge varsayılanı
st = re.sub(r"<w:docDefaults>.*?</w:docDefaults>",
            f'<w:docDefaults><w:rPrDefault><w:rPr>{font(11)}</w:rPr></w:rPrDefault>'
            '<w:pPrDefault><w:pPr><w:spacing w:after="100" w:line="264" w:lineRule="auto"/></w:pPr></w:pPrDefault></w:docDefaults>',
            st, flags=re.S)
govde = '<w:spacing w:before="0" w:after="100" w:line="264" w:lineRule="auto"/><w:jc w:val="both"/>'
for sid in ("Normal", "BodyText", "FirstParagraph"):
    stil(sid, govde, font(11))
stil("Compact", '<w:spacing w:before="20" w:after="20" w:line="252" w:lineRule="auto"/>', font(11))
stil("Title", '<w:spacing w:before="0" w:after="120"/><w:jc w:val="left"/>', font(24, MUREKKEP, True))
stil("Subtitle", '<w:spacing w:before="0" w:after="200"/>', font(13, IKINCIL))
stil("Heading1", '<w:keepNext/><w:spacing w:before="360" w:after="140"/><w:pBdr><w:bottom w:val="single" w:sz="6" w:space="4" w:color="' + VURGU + '"/></w:pBdr><w:outlineLvl w:val="0"/>',
     font(16, MUREKKEP, True))
stil("Heading2", '<w:keepNext/><w:spacing w:before="220" w:after="80"/><w:outlineLvl w:val="1"/>', font(12.5, VURGU, True))
stil("Heading3", '<w:keepNext/><w:spacing w:before="160" w:after="60"/><w:outlineLvl w:val="2"/>', font(11, MUREKKEP, True))
stil("TableCaption", '<w:keepNext/><w:spacing w:before="160" w:after="60"/><w:jc w:val="left"/>', font(10, IKINCIL, True))
stil("ImageCaption", '<w:spacing w:before="40" w:after="200"/><w:jc w:val="left"/>', font(10, IKINCIL, True))
stil("Caption", '<w:spacing w:before="40" w:after="160"/>', font(10, IKINCIL, True))
stil("CaptionedFigure", '<w:keepNext/><w:spacing w:before="120" w:after="0"/><w:jc w:val="center"/>', font(11))
stil("Figure", '<w:keepNext/><w:spacing w:before="120" w:after="0"/><w:jc w:val="center"/>', font(11))
stil("BlockText", '<w:spacing w:before="80" w:after="120"/><w:ind w:left="240"/><w:pBdr><w:left w:val="single" w:sz="18" w:space="8" w:color="' + VURGU + '"/></w:pBdr><w:shd w:val="clear" w:color="auto" w:fill="EEF6F6"/>',
     font(10.5, MUREKKEP))
stil("FootnoteText", '<w:spacing w:after="0"/>', font(9, IKINCIL))

# tablo stili: ince yatay çizgiler, gri başlık satırı, 10 pt (tablolar yoğun; gövde 11 pt)
m = re.search(r'(<w:style w:type="table"[^>]*w:styleId="Table".*?</w:style>)', st, re.S)
tablo = f'''<w:style w:type="table" w:default="1" w:styleId="Table"><w:name w:val="Table"/><w:uiPriority w:val="59"/><w:qFormat/>
<w:pPr><w:spacing w:before="0" w:after="0" w:line="240" w:lineRule="auto"/><w:jc w:val="left"/></w:pPr><w:rPr>{font(10)}</w:rPr>
<w:tblPr><w:tblInd w:w="0" w:type="dxa"/><w:tblBorders><w:top w:val="single" w:sz="8" w:color="{IKINCIL}"/><w:bottom w:val="single" w:sz="8" w:color="{IKINCIL}"/>
<w:insideH w:val="single" w:sz="4" w:color="D9DDE3"/></w:tblBorders><w:tblCellMar><w:top w:w="50" w:type="dxa"/><w:left w:w="90" w:type="dxa"/>
<w:bottom w:w="50" w:type="dxa"/><w:right w:w="90" w:type="dxa"/></w:tblCellMar></w:tblPr>
<w:tblStylePr w:type="firstRow"><w:rPr><w:b/><w:color w:val="{MUREKKEP}"/></w:rPr><w:tblPr/><w:tcPr><w:tcBorders><w:bottom w:val="single" w:sz="8" w:color="{IKINCIL}"/></w:tcBorders>
<w:shd w:val="clear" w:color="auto" w:fill="F2F4F6"/></w:tcPr></w:tblStylePr></w:style>'''
st = st.replace(m.group(1), tablo)
dosyalar["word/styles.xml"] = st.encode("utf-8")

# A4, 2,5 cm kenar boşluğu
belge = dosyalar["word/document.xml"].decode("utf-8")
SECT = ('<w:sectPr><w:footerReference w:type="default" r:id="rIdAltBilgi"/><w:pgSz w:w="11906" w:h="16838"/>'
        '<w:pgMar w:top="1361" w:right="1304" w:bottom="1361" w:left="1304" w:header="709" w:footer="567" w:gutter="0"/></w:sectPr>')
belge = re.sub(r"<w:sectPr.*?</w:sectPr>|<w:sectPr\s*/>", "", belge, flags=re.S)
belge = belge.replace("</w:body>", SECT + "</w:body>")
if 'xmlns:r=' not in belge[:2000]:
    belge = belge.replace("<w:document ", '<w:document xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" ', 1)
# alt bilgi: grup kodu + sayfa numarası
dosyalar["word/footer1.xml"] = (
    '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:ftr xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
    f'<w:p><w:pPr><w:tabs><w:tab w:val="right" w:pos="9298"/></w:tabs></w:pPr><w:r><w:rPr>{font(8, IKINCIL)}</w:rPr>'
    '<w:t xml:space="preserve">BSM 461 · Dönem Projesi · Grup G211210553 · Şablon 3 IoT</w:t></w:r>'
    f'<w:r><w:rPr>{font(8, IKINCIL)}</w:rPr><w:tab/></w:r><w:r><w:rPr>{font(8, IKINCIL)}</w:rPr><w:fldChar w:fldCharType="begin"/></w:r>'
    f'<w:r><w:rPr>{font(8, IKINCIL)}</w:rPr><w:instrText xml:space="preserve"> PAGE </w:instrText></w:r>'
    f'<w:r><w:rPr>{font(8, IKINCIL)}</w:rPr><w:fldChar w:fldCharType="end"/></w:r></w:p></w:ftr>').encode("utf-8")
rel = dosyalar["word/_rels/document.xml.rels"].decode("utf-8")
rel = rel.replace("</Relationships>", '<Relationship Id="rIdAltBilgi" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/footer" Target="footer1.xml"/></Relationships>')
dosyalar["word/_rels/document.xml.rels"] = rel.encode("utf-8")
ct = dosyalar["[Content_Types].xml"].decode("utf-8")
ct = ct.replace("</Types>", '<Override PartName="/word/footer1.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.footer+xml"/></Types>')
dosyalar["[Content_Types].xml"] = ct.encode("utf-8")
dosyalar["word/document.xml"] = belge.encode("utf-8")

with zipfile.ZipFile(BURASI / "sablon.docx", "w", zipfile.ZIP_DEFLATED) as cik:
    for ad, icerik in dosyalar.items():
        cik.writestr(ad, icerik)
print("yazıldı:", BURASI / "sablon.docx")
