#!/usr/bin/env bash
# Z11 kırılma deneyi K1d — akış işi açıkken Kafka 60 s durursa akış ne yapar? (Kişi 2)
#
# Neden ayrı: K1a'da akış işi, 'sensorler' konusu henüz yokken başlatıldığı için Kafka durdurulmadan ÖNCE
# UnknownTopicOrPartitionException ile durdu (K1a_akis.log, 21:33:36). Konu artık var; akış gözlemi burada yapılır.
#
# Depo kökünde, kit çalışırken:   caffeinate -i bash kanit/kirilma-deneyi/k1d_akis_kafka_durdur.sh   (≈ 8 dk)
set -u
cd "$(dirname "$0")/../.."
OUT=kanit/kirilma-deneyi
OLAY="$OUT/olaylar_K1d.log"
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
kafka_hazir || { not_al "HATA kafka healthy degil"; exit 1; }
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic sensorler >> "$OLAY" 2>&1

not_al "K1d akis isi baslatiliyor (K1d_akis.log)"
docker compose exec -T spark spark-submit is/akis_iskelet.py --sablon iot > "$OUT/K1d_akis.log" 2>&1 &
AKIS=$!
sleep 90
not_al "K1d akis isi durumu (uretici oncesi): $(kill -0 $AKIS 2>/dev/null && echo calisiyor || echo DURMUS)"
not_al "K1d uretici basladi: --hiz 100 --sure 300 konu=sensorler"
docker compose exec -T araclar python araclar/uretici.py --grup G211210553 --sablon iot --hiz 100 --sure 300 \
  --gec-orani 0 --kirli-orani 0 --tekrar-orani 0 > "$OUT/K1d_uretici.log" 2>&1 &
URET=$!
sleep 90;  not_al "K1d KAFKA STOP (akis: $(kill -0 $AKIS 2>/dev/null && echo calisiyor || echo DURMUS))"
docker compose stop kafka >> "$OLAY" 2>&1
sleep 30;  not_al "K1d kesinti 30. saniye (akis: $(kill -0 $AKIS 2>/dev/null && echo calisiyor || echo DURMUS))"
sleep 30;  not_al "K1d KAFKA START (akis: $(kill -0 $AKIS 2>/dev/null && echo calisiyor || echo DURMUS))"
docker compose start kafka >> "$OLAY" 2>&1
kafka_hazir && not_al "K1d kafka healthy" || not_al "K1d kafka healthy OLMADI"
wait $URET; not_al "K1d uretici bitti: $(grep -o 'toplam [0-9.]* olay' "$OUT/K1d_uretici.log" | tail -1)"
sleep 60
not_al "K1d akis isi son durum: $(kill -0 $AKIS 2>/dev/null && echo 'hala calisiyor' || echo 'kendiliginden durmus')"
kill $AKIS 2>/dev/null; docker compose restart spark >> "$OLAY" 2>&1
not_al "BITTI"
echo "✅ Bitti. Claude'a haber verin."
