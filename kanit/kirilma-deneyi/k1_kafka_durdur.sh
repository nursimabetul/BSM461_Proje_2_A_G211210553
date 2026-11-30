#!/usr/bin/env bash
# Z11 kırılma deneyi K1 — "Akış çalışırken Kafka durursa ne olur?" (Kişi 2 · H10 kapanış slaytı önerisi)
#
# Depo kökünde, kit çalışırken (docker compose up -d) çalıştırın:
#   bash kanit/kirilma-deneyi/k1_kafka_durdur.sh
# Toplam süre ≈ 20 dakika. Bu sürede bilgisayarı uyutmayın, Docker'ı kapatmayın.
#
# Üç parça:
#   K1a  kısa kesinti: üretici 240 s çalışır, 60. saniyede Kafka 60 s durdurulur. Akış işi aynı anda açıktır.
#   K1b  uzun kesinti: üretici 600 s çalışır, 60. saniyede Kafka 420 s durdurulur
#        (üreticinin teslim zaman aşımı, librdkafka message.timeout.ms varsayılanı 300 s'den uzun).
#   K1c  kalıcılık: K1a konusu sayılır, Kafka yeniden başlatılır, yeniden sayılır (tek broker, tek kopya, disk duruyor).
# Kayıp ve çift sayımın temiz ölçülmesi için üretici geç/kirli/tekrar oranları 0 ile çalışır.
set -u
cd "$(dirname "$0")/../.."
OUT=kanit/kirilma-deneyi
mkdir -p "$OUT"
GRUP=G211210553
OLAY="$OUT/olaylar.log"                                      # duvar saati zaman çizelgesi
zaman() { date -u +%Y-%m-%dT%H:%M:%SZ; }
not_al() { echo "$(zaman) | $*" | tee -a "$OLAY"; }
kafka_hazir() {
  for i in $(seq 1 60); do
    docker compose ps kafka --format '{{.Health}}' 2>/dev/null | grep -q healthy && return 0
    sleep 2
  done
  return 1
}

: > "$OLAY"
not_al "BASLA makine=$(sysctl -n hw.model 2>/dev/null || uname -m) docker=$(docker --version | cut -d, -f1)"
docker compose ps > "$OUT/compose_ps_once.txt"
kafka_hazir || { not_al "HATA kafka healthy degil"; exit 1; }

# ── K1a: kısa kesinti + akış işi ────────────────────────────────────────────
not_al "K1a akis isi baslatiliyor (konsol ciktisi: K1a_akis.log)"
docker compose exec -T spark spark-submit is/akis_iskelet.py --sablon iot > "$OUT/K1a_akis.log" 2>&1 &
AKIS=$!
sleep 90                                                   # Spark'ın açılması ve ilk mikro-toplu
not_al "K1a uretici basladi: --hiz 100 --sure 240 konu=sensorler"
docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon iot --hiz 100 --sure 240 \
  --gec-orani 0 --kirli-orani 0 --tekrar-orani 0 > "$OUT/K1a_uretici.log" 2>&1 &
URET=$!
sleep 60;  not_al "K1a KAFKA STOP";  docker compose stop kafka >> "$OLAY" 2>&1
sleep 60;  not_al "K1a KAFKA START"; docker compose start kafka >> "$OLAY" 2>&1
kafka_hazir && not_al "K1a kafka healthy" || not_al "K1a kafka healthy OLMADI"
wait $URET; not_al "K1a uretici bitti: $(grep -o 'toplam [0-9.]* olay' "$OUT/K1a_uretici.log" | tail -1)"
sleep 60                                                   # akış işinin son mikro-toplularını görmek için
not_al "K1a akis isi durumu: $(kill -0 $AKIS 2>/dev/null && echo 'hala calisiyor' || echo 'kendiliginden durmus')"
kill $AKIS 2>/dev/null; docker compose restart spark >> "$OLAY" 2>&1   # spark-submit kapsayıcı içinde kalmasın
N=$(grep -o 'toplam [0-9.]* olay' "$OUT/K1a_uretici.log" | tail -1 | tr -dc '0-9')
docker compose exec -T araclar python araclar/kisi2_kirilma_say.py --konu sensorler --etiket K1a \
  --uretici-toplam "${N:-0}" --cikti $OUT | tee -a "$OLAY"

# ── K1c: kalıcılık — yeniden başlatma sonrası aynı sayı mı? ──────────────────
not_al "K1c KAFKA RESTART"; docker compose restart kafka >> "$OLAY" 2>&1
kafka_hazir && not_al "K1c kafka healthy" || not_al "K1c kafka healthy OLMADI"
docker compose exec -T araclar python araclar/kisi2_kirilma_say.py --konu sensorler --etiket K1c \
  --uretici-toplam "${N:-0}" --cikti $OUT | tee -a "$OLAY"

# ── K1b: uzun kesinti (akış işi kapalı, ayrı konu) ───────────────────────────
not_al "K1b uretici basladi: --hiz 100 --sure 600 konu=kirilma_k1b"
docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon iot --hiz 100 --sure 600 \
  --konu kirilma_k1b --gec-orani 0 --kirli-orani 0 --tekrar-orani 0 > "$OUT/K1b_uretici.log" 2>&1 &
URET=$!
sleep 60;  not_al "K1b KAFKA STOP";  docker compose stop kafka >> "$OLAY" 2>&1
sleep 420; not_al "K1b KAFKA START"; docker compose start kafka >> "$OLAY" 2>&1
kafka_hazir && not_al "K1b kafka healthy" || not_al "K1b kafka healthy OLMADI"
wait $URET; not_al "K1b uretici bitti: $(grep -o 'toplam [0-9.]* olay' "$OUT/K1b_uretici.log" | tail -1)"
N=$(grep -o 'toplam [0-9.]* olay' "$OUT/K1b_uretici.log" | tail -1 | tr -dc '0-9')
docker compose exec -T araclar python araclar/kisi2_kirilma_say.py --konu kirilma_k1b --etiket K1b \
  --uretici-toplam "${N:-0}" --cikti $OUT | tee -a "$OLAY"

docker compose logs --no-color --since 40m kafka > "$OUT/kafka.log" 2>&1
docker compose ps > "$OUT/compose_ps_sonra.txt"
not_al "BITTI"
echo
echo "✅ Bitti. Şimdi $OUT klasörünü (ya da yalnız olaylar.log ve *_sayim.json dosyalarını) Claude'a iletin."
