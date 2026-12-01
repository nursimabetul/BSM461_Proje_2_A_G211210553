# Akış hattı deneyleri — watermark ve yeniden başlatma (Adım 11.4–11.5 · Z8)

Grup **G211210553** · Şablon 3 (IoT). Çalıştıran: Kişi 2 (Abdurrahman Doğan), 1 Aralık 2026, MacBook Air M2, Docker.
Tek komut: `kanit/akis-deneyi/k2_akis_deneyleri.sh` (≈ 25 dk, her çalıştırmada yeni konu adları).
İşler: `is/kisi2_watermark_deneyi.py`, `is/kisi2_restart_deneyi.py`. Sayım: `araclar/kisi2_kirilma_say.py`.
Özet ve grafik: `analiz/kisi2_akis_deneyleri.py` → `kanit/akis-deneyi/K2_ozet.json`, `kanit/grafikler/kisi2_watermark_deneyi.png`.
Ölçüm tablosu: `kanit/olcumler.csv`, `deney=akis`.

Kişi 3'ün akış işi (`is/akis_iskelet.py`) ve ilk deneyleri bu deneylerin temelidir. Bu deneyler aynı geçerlilik kuralını ve
aynı 1 dk pencereyi, sayımın doğrusu ve üretici sayacı kaydedilerek tekrarlar.

## 1. Watermark deneyi (Adım 11.4)

**Düzen.** Üretici 100 olay/s × 300 s, kirli/tekrar oranları kit varsayılanı (0,002). Önce kartın geç oranıyla (0,15),
sonra 0,3 ile. Aynı akış **dört watermark süresiyle (5, 10, 20, 30 dk) aynı anda** sayıldı: dört ayar aynı olayları aynı
sırayla gördü. Doğru sayı: konudaki geçerli mesajlar (akış işiyle aynı kural, Kafka'dan baştan okundu).

| | geç oranı 0,15 (kart) | geç oranı 0,30 |
|---|---|---|
| Üretici sayacı | 29.345 | 29.366 |
| Kafka'daki mesaj (tekrarlar dahil) | 29.425 | 29.427 |
| Kirli (geçerlilik kuralına uymayan) | 61 | 54 |
| **Geçerli mesaj = doğru sayı** | **29.364** | **29.373** |
| Sayılmayan · watermark 5 dk | 3.437 (%11,70) | 6.686 (%22,76) |
| Sayılmayan · watermark 10 dk | 2.717 (%9,25) | 5.331 (%18,15) |
| Sayılmayan · watermark 20 dk | 1.316 (%4,48) | 2.506 (%8,53) |
| **Sayılmayan · watermark 30 dk** | **0 (%0)** | **0 (%0)** |

**Ne gördük.** Watermark kısaldıkça geç olayların bir kısmı pencere kapandıktan sonra geldiği için atılıyor. Geç oranı iki
katına çıkınca kayıp da yaklaşık iki katına çıkıyor (5 dk: %11,7 → %22,8). Kartta geç olaylar en fazla 30 dk gecikiyor.
**30 dk'lık watermark iki oranda da hiçbir geçerli olayı kaçırmadı** ve kartın ≤ %1 kayıp sınırını karşılayan tek seçenek oldu.

**Tekrarların etkisi.** Akış işi tekilleştirme yapmıyor: geçerli mesajların 80'i (0,15) ve 61'i (0,30) aynı olayın ikinci
kopyası. Bunlar sayıma girdi. Sayım gerçek olay sayısından %0,27 / %0,21 fazla (29.364 ↔ 29.284 benzersiz).

**Neden 30 dk ve uyarı 120 s ile çelişmiyor mu?** Watermark yalnız bir pencerenin **ne zaman kesinleşip durumdan atılacağını**
belirler, sonucun ne zaman görüneceğini belirlemez. Akış işi `update` kipinde her 10 s'de güncel pencere sayımlarını yazıyor
(konsol ve MongoDB). Bu yüzden uyarı için gereken erken sonuç 120 s içinde çıkıyor. Bedeli: sonuçlar 30 dk boyunca
güncellenebilir (MongoDB'de `replaceOne` ile üzerine yazılır) ve Spark 30 dk'lık durumu bellekte tutar. `append` kipiyle
yazan S3 çıktısında ise pencere ancak watermark geçince, yani en erken 31 dk sonra görünür. O yol uyarı için değil, kesin
arşiv içindir.

## 2. Yeniden başlatma deneyi (Adım 11.5)

**Düzen.** Kafka konusu → S3 Parquet (`append`, checkpoint S3'te, 5 s'de bir mikro-toplu). Üretici 100 olay/s × 240 s.
120. saniyede **Spark kapsayıcısı iş çalışırken zorla yeniden başlatıldı** (`docker compose restart spark`). İş aynı
checkpoint ile yeniden açıldı. Sonunda S3'teki her satırın Kafka koordinatı (bölüm, ofset) Kafka'daki mesajlarla karşılaştırıldı.

| | Sayı |
|---|---|
| Kafka'daki mesaj | 23.604 |
| S3'te okunan satır (`_spark_metadata` ile) | 23.604 |
| Kafka'da olup S3'te olmayan (kayıp) | **0** |
| Aynı (bölüm, ofset) iki kez yazılmış (çift) | **0** |
| Klasördeki bütün Parquet dosyaları, metadata yok sayılarak | 145 dosya, 23.604 satır |

**Ne gördük.** Zorla kapatmaya rağmen kayıp ve çift yok. Mekanizma: Spark, işlediği ofset aralığını önce checkpoint'e
(`offsets/`) yazıyor, sonra veriyi yazıyor, en son toplunun bittiğini dosya kaynağı günlüğüne (`_spark_metadata`) işliyor.
Yeniden açılınca bitmemiş topluyu aynı ofsetlerle **yeniden** çalıştırıyor. Okuyucu yalnız günlükteki dosyaları gördüğü için
yarım kalmış bir yazma görünmez. Bu deneyde klasörde yetim dosya da kalmadı.

**Teslim garantisi.** Kafka → Spark → S3 dosya çıktısı: **tam bir kez** (checkpoint + idempotent dosya günlüğü).
Kafka → Spark → MongoDB (Kişi 1): en az bir kez + deterministik `_id` ile upsert → servis belgesinde etkin olarak bir kez.
Üretici → Kafka: K1b'ye göre 5 dk'dan uzun Kafka kesintisinde kayıp var. Bu yüzden uçtan uca "tam bir kez" denemez.

**Sınır.** Bu deney ana akış işini değil, aynı Kafka kaynağını S3'e olduğu gibi yazan küçük bir işi yeniden başlattı.
Ana işin `append` çıktısı ancak 30 dk watermark geçince yazdığından, aynı denemeyi ana işle yapmak 45 dakikadan uzun sürerdi.
Mekanizma (checkpoint + dosya günlüğü) iki işte aynıdır. Kişi 3'ün `is/exactly_once_test.py` testi de aynı yaklaşımı kullanır.
