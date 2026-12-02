#!/usr/bin/env bash
# Raporu derler: rapor/bolumler/*.md → rapor/BSM461_Proje_2_G211210553.docx (+ PDF, LibreOffice varsa)
# Kullanım (depo kökünde):  bash rapor/derle.sh
# Gerekenler: pandoc (≥ 3), python3; PDF için LibreOffice (soffice).
set -euo pipefail
cd "$(dirname "$0")"
AD=BSM461_Proje_2_G211210553
[ -f sablon.docx ] || python3 sablon_olustur.py
# bölümler sırayla; görsel yolları bölüm klasörüne göredir (../kanit/...)
cd bolumler
pandoc $(ls [0-9][0-9]-*.md | sort) -f markdown -t docx --reference-doc=../sablon.docx --resource-path=.:..:../.. -o "../$AD.docx"
cd ..
python3 duzen.py "$AD.docx"   # tabloların ve ara başlıkların sayfa sonunda bölünmesini önler
echo "yazıldı: rapor/$AD.docx"
if command -v soffice >/dev/null 2>&1; then
  soffice --headless --convert-to pdf "$AD.docx" >/dev/null 2>&1 && echo "yazıldı: rapor/$AD.pdf"
fi
