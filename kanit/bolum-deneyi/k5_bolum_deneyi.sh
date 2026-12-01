#!/usr/bin/env bash
# Z5 · Bölüm 7 — karıştırma bölüm sayısı (8 ↔ 16) deneyi, kayıtlı ve tekrarlanabilir (Kişi 2)
#
# Depo kökünde, kit çalışırken:   caffeinate -i bash kanit/bolum-deneyi/k5_bolum_deneyi.sh
# Süre: temiz Delta tablosu zaten varsa ≈ 10 dk; yoksa önce veri üretilip toplu iş bir kez çalışır (+10–15 dk).
#
#  0  Hazırlık: s3a://tablolar/iot (temiz Delta tablosu) yoksa
#       uretici --toplu 3000000 --gun 14  →  toplu_is.py bir kez (çıktısı ham kayıt olarak saklanır).
#       toplu_is.py /tmp içinde çalıştırılır: depodaki kanit/explain-*.txt dosyalarının üzerine yazmaz.
#  1  Üç tur. Her turda 8 ve 16 bölüm ayrı Spark oturumunda (yeni JVM) çalışır: 1 ısınma + 1 ölçüm.
#     Sıra tur tur değişir (8,16 · 16,8 · 8,16): makinenin zamanla değişen durumu iki ayara eşit dağılır.
#  Ölçülen: is/toplu_is.py'deki iki toplu sorunun collect süreleri (toplu_is.py ile aynı tanım).
set -u
cd "$(dirname "$0")/../.."
KOS=$(date -u +%Y%m%dT%H%M%S)
D=kanit/bolum-deneyi/K5_$KOS
mkdir -p "$D"
OLAY="$D/olaylar.log"
zaman() { date -u +%Y-%m-%dT%H:%M:%SZ; }
not_al() { echo "$(zaman) | $*" | tee -a "$OLAY"; }
spark_sifirla() { docker compose restart spark >> "$OLAY" 2>&1; sleep 5; }

not_al "BASLA kosu=$KOS makine=$(sysctl -n hw.model 2>/dev/null || uname -m) commit=$(git rev-parse --short HEAD)"
docker compose ps spark --format '{{.State}}' | grep -q running || { not_al "HATA: spark calismiyor (docker compose up -d)"; exit 1; }
docker info --format 'docker={{.ServerVersion}} cekirdek={{.NCPU}} bellek_bayt={{.MemTotal}}' | tee "$D/ortam.txt" | sed 's/^/ortam: /' | tee -a "$OLAY"
spark_sifirla                                                  # arka planda kalmış iş olmasın

# ── 0. Hazırlık ────────────────────────────────────────────────────────────────
VAR=$(docker compose exec -T araclar python -c "
import sys; sys.path.insert(0, 'araclar')
from ortak import s3
r = s3().list_objects_v2(Bucket='tablolar', Prefix='iot/_delta_log/', MaxKeys=1)
b = s3().list_objects_v2(Bucket='ham', Prefix='boyut/iot/sensorler.csv', MaxKeys=1)
print(1 if r.get('KeyCount', 0) and b.get('KeyCount', 0) else 0)" 2>>"$OLAY" | tr -dc '01')
if [ "${VAR:-0}" != "1" ]; then
  not_al "HAZIRLIK: temiz Delta tablosu yok -> veri uretiliyor (--toplu 3000000 --gun 14)"
  docker compose exec -T araclar python araclar/uretici.py --grup G211210553 --sablon iot --toplu 3000000 --gun 14 \
    > "$D/hazirlik_uretici.log" 2>&1 || { not_al "HATA: uretici (bkz. hazirlik_uretici.log)"; exit 1; }
  not_al "HAZIRLIK: toplu_is.py calisiyor (cikti: hazirlik_toplu_is.log)"
  docker compose exec -T -w /tmp spark spark-submit /kit/is/toplu_is.py --sablon iot \
    > "$D/hazirlik_toplu_is.log" 2>&1 || { not_al "HATA: toplu_is (bkz. hazirlik_toplu_is.log)"; exit 1; }
  spark_sifirla
  not_al "HAZIRLIK bitti"
else
  not_al "HAZIRLIK: temiz Delta tablosu ve sensorler.csv zaten var, kullaniliyor"
fi

# ── 1. Ölçüm turları ──────────────────────────────────────────────────────────
for TUR in 1 2 3; do
  if [ $((TUR % 2)) -eq 1 ]; then SIRA="8 16"; else SIRA="16 8"; fi
  for B in $SIRA; do
    not_al "TUR $TUR bolum=$B basliyor"
    docker compose exec -T spark spark-submit is/kisi2_bolum_deneyi.py --bolum "$B" --tur "$TUR" --isinma 1 \
      --cikti "$D/kosular.jsonl" > "$D/spark_b${B}_t${TUR}.log" 2>&1 || not_al "UYARI: bolum=$B tur=$TUR hata verdi"
    grep "^SONUC" "$D/spark_b${B}_t${TUR}.log" | tee -a "$OLAY"
  done
done
not_al "BITTI kosu=$KOS  -> $D/kosular.jsonl"
echo "✅ Bitti. Claude'a haber verin."
