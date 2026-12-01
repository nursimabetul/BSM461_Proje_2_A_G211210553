#!/usr/bin/env bash
# Z8 · Adım 11.4–11.5 — akış hattı deneyleri, kayıtlı ve tekrarlanabilir (Kişi 2)
#
# Depo kökünde, kit çalışırken:   caffeinate -i bash kanit/akis-deneyi/k2_akis_deneyleri.sh     (≈ 25 dk)
#
#  W15  kartın geç oranı (0,15) · 100 olay/s × 300 s · aynı akış 4 watermark ile (5/10/20/30 dk) aynı anda sayılır
#  W30  geç oranı 0,3 · aynı süre ve hız
#       Kirli/tekrar oranları kit varsayılanı (0,002 / 0,002) → tekrarların sayıma etkisi de görülür.
#       Doğru sayı: konudaki geçerli mesajlar (araclar/kisi2_kirilma_say.py, akış işiyle aynı geçerlilik kuralı).
#  R    yeniden başlatma: Kafka → S3 Parquet (append, checkpoint S3); 120. saniyede Spark kapsayıcısı ZORLA
#       yeniden başlatılır, iş aynı checkpoint ile yeniden açılır; sonunda S3 ↔ Kafka (bölüm, ofset) karşılaştırılır.
set -u
cd "$(dirname "$0")/../.."
OUT=kanit/akis-deneyi
mkdir -p "$OUT"
KOS=$(date -u +%Y%m%dT%H%M%S)                   # konular ve S3 yolu her çalıştırmada yeni: tekrar çalıştırmak güvenli
OLAY="$OUT/olaylar_$KOS.log"
zaman() { date -u +%Y-%m-%dT%H:%M:%SZ; }
not_al() { echo "$(zaman) | $*" | tee -a "$OLAY"; }
konu_ac() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create \
    --if-not-exists --topic "$1" --partitions 3 --replication-factor 1 >> "$OLAY" 2>&1
}
spark_sifirla() { docker compose restart spark >> "$OLAY" 2>&1; sleep 5; }

not_al "BASLA kosu=$KOS makine=$(sysctl -n hw.model 2>/dev/null || uname -m)"
docker compose ps kafka --format '{{.Health}}' | grep -q healthy || { not_al "HATA: kafka healthy degil (docker compose up -d)"; exit 1; }

for ORAN in 15 30; do
  K="k2_wm${ORAN}_$KOS"; D="$OUT/W${ORAN}_$KOS"; mkdir -p "$D"
  konu_ac "$K"
  not_al "W$ORAN watermark isi basliyor konu=$K"
  docker compose exec -T spark spark-submit is/kisi2_watermark_deneyi.py --konu "$K" --cikti "$D" > "$D/spark.log" 2>&1 &
  JOB=$!
  sleep 75
  not_al "W$ORAN uretici basladi: --hiz 100 --sure 300 --gec-orani 0.$ORAN"
  docker compose exec -T araclar python araclar/uretici.py --grup G211210553 --sablon iot --hiz 100 --sure 300 \
    --konu "$K" --gec-orani "0.$ORAN" > "$D/uretici.log" 2>&1
  not_al "W$ORAN uretici bitti: $(grep -o 'toplam [0-9.]* olay' "$D/uretici.log" | tail -1)"
  sleep 60                                                     # son mikro-topluların yazılması
  not_al "W$ORAN watermark isi durumu: $(kill -0 $JOB 2>/dev/null && echo calisiyor || echo DURMUS)"
  kill $JOB 2>/dev/null; spark_sifirla
  N=$(grep -o 'toplam [0-9.]* olay' "$D/uretici.log" | tail -1 | tr -dc '0-9')
  docker compose exec -T araclar python araclar/kisi2_kirilma_say.py --konu "$K" --etiket "W$ORAN" \
    --uretici-toplam "${N:-0}" --cikti "$D" | tee -a "$OLAY"
done

# ── R: yeniden başlatma ────────────────────────────────────────────────────────
K="k2_restart_$KOS"; D="$OUT/R_$KOS"; mkdir -p "$D"; YOL="s3a://islenmis/kisi2_restart_$KOS"
konu_ac "$K"
not_al "R akis isi basliyor (1. calisma) konu=$K yol=$YOL"
docker compose exec -T spark spark-submit is/kisi2_restart_deneyi.py --kip akis --konu "$K" --yol "$YOL" > "$D/spark_1.log" 2>&1 &
sleep 75
not_al "R uretici basladi: --hiz 100 --sure 240"
docker compose exec -T araclar python araclar/uretici.py --grup G211210553 --sablon iot --hiz 100 --sure 240 \
  --konu "$K" > "$D/uretici.log" 2>&1 &
URET=$!
sleep 120
not_al "R SPARK ZORLA YENIDEN BASLATILIYOR (is calisirken)"
spark_sifirla
not_al "R akis isi yeniden basliyor (2. calisma, ayni checkpoint)"
docker compose exec -T spark spark-submit is/kisi2_restart_deneyi.py --kip akis --konu "$K" --yol "$YOL" > "$D/spark_2.log" 2>&1 &
JOB=$!
wait $URET; not_al "R uretici bitti: $(grep -o 'toplam [0-9.]* olay' "$D/uretici.log" | tail -1)"
sleep 60
kill $JOB 2>/dev/null; spark_sifirla
not_al "R dogrulama"
docker compose exec -T spark spark-submit is/kisi2_restart_deneyi.py --kip dogrula --konu "$K" --yol "$YOL" \
  --rapor "$D/R_dogrulama.json" > "$D/dogrulama.log" 2>&1
grep "^SONUC" "$D/dogrulama.log" | tee -a "$OLAY"
N=$(grep -o 'toplam [0-9.]* olay' "$D/uretici.log" | tail -1 | tr -dc '0-9')
docker compose exec -T araclar python araclar/kisi2_kirilma_say.py --konu "$K" --etiket R --uretici-toplam "${N:-0}" \
  --cikti "$D" | tee -a "$OLAY"
not_al "BITTI kosu=$KOS"
echo "✅ Bitti. Claude'a haber verin."
