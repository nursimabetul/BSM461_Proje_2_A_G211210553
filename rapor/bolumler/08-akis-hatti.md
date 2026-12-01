# 8. Akış hattı (Z8)

## Ne yaptık?

**Kafka konusu.** Sensör olayları `sensorler` konusuna 3 bölümle ve `sensor_id` anahtarıyla yazılıyor. Üretici `acks=all`
ve idempotent (kitte tek broker olduğu için `acks=all` tek kopyanın onayı demek; Bölüm 6). Kişi 3 aynı üreticiyi 1, 3 ve 6
bölümlü konularla, her bölüme bir tüketici koyarak çalıştırdı (`kanit/ham çıktı kanıtlar/partition deneyleri/`). 3 bölümde
tüketicilerin okuduğu mesajlar 4.058 / 3.473 / 4.268 (en dolu ÷ ortalama 1,09), 6 bölümde 1.581 ile 2.369 arası (1,21).
Tek tüketicili okumada 1, 3 ve 6 bölüm arasında hız farkı yok (11.000 mesaj, 3,4–3,8 s; `kanit/partition_deneyleri_1.png`).

**Akış işi** (`is/akis_iskelet.py`, Kişi 3) Kafka'dan okuyup iki soruyu cevaplıyor: her 1 dakikalık olay zamanı penceresinde
bölgelerin ortalama sıcaklık, nem ve titreşimi; bölge başına olay hızı ve olay zamanı ile işleme zamanı arasındaki gecikme.
Ayarlar:

- Pencere: 1 dk, olay zamanına (`olay_zamani`) göre.
- Watermark: 30 dk.
- Çıktı: `update` kipi, 10 s tetikleyici, konsol ve MongoDB; `append` kipi, 30 s tetikleyici, S3 Parquet (checkpoint S3'te).

**Watermark deneyi.** Aynı akışı dört watermark süresiyle (5, 10, 20, 30 dk) aynı anda saydık ve sonucu konudaki geçerli
mesaj sayısıyla (doğru sayı) karşılaştırdık (Tablo 8.1, Şekil 8.1). Üretici 100 olay/s × 300 s; geç oranı önce senaryo
kartındaki 0,15, sonra 0,30.

Table: Tablo 8.1 — Watermark süresine göre sayılmayan geçerli olay. Kaynak: `kanit/akis-deneyi/K2_ozet.json`, `kanit/olcumler.csv` (deney=akis).

| | Geç oranı 0,15 (kart) | Geç oranı 0,30 |
|-----------------------------|-------------------------|-------------------------|
| Doğru sayı (geçerli mesaj) | 29.364 | 29.373 |
| Watermark 5 dk | 3.437 (%11,70) | 6.686 (%22,76) |
| Watermark 10 dk | 2.717 (%9,25) | 5.331 (%18,15) |
| Watermark 20 dk | 1.316 (%4,48) | 2.506 (%8,53) |
| **Watermark 30 dk** | **0 (%0)** | **0 (%0)** |

![Şekil 8.1 — Watermark süresi ile kaçırılan geçerli olay oranı. Kaynak: `kanit/grafikler/kisi2_watermark_deneyi.png`](../kanit/grafikler/kisi2_watermark_deneyi.png){width=14cm}

**Yeniden başlatma deneyi.** Kafka'dan S3'e Parquet yazan bir akış işini 120. saniyede Spark kapsayıcısını zorla yeniden
başlatarak kestik; iş aynı checkpoint ile devam etti. Sonunda S3'teki her satırın Kafka koordinatını (bölüm, ofset)
konudakilerle eşleştirdik: Kafka'da 23.604 mesaj, S3'te 23.604 satır; kayıp 0, aynı ofsetin iki kez yazılması 0
(`kanit/akis_deneyleri_kisi2.md` §2).

## Neden böyle yaptık?

**3 bölüm, `sensor_id` anahtarı.** Aynı anahtar hep aynı bölüme gittiği için bir sensörün olayları kendi içinde sıralı kalıyor.
Bölüm sayısı tüketici paralelliğinin üst sınırıdır ve sonradan artırılırsa anahtar → bölüm eşlemesi değişir, sıra bozulur
(H10). Kitte üretici 100 olay/s gönderiyor; 3 bölüm akış işinin 3 görevle okumasına yetiyor. 6 bölümde dağılım daha
dengesiz (1,21) ve tek tüketicide hız kazancı yok.

Gerçek ölçekte 3 bölüm yetmez. Tepe giriş 480.000 olay/s, 68,9 MB/s (Bölüm 4); 3 bölümde her bölüm ve onu okuyan tek görev
160.000 olay/s (~23 MB/s) taşımak zorunda kalır. Gereken sayı = tepe hız ÷ bir görevin bir bölümden sürdürebildiği hız.
İkinci terimi kitte ölçemedik: Kişi 3'ün tek tüketici testinde 3,4 s'lik sürenin 3,3 s'si tüketici grubunun dengelenmesi
(rebalance), yani okuma hızı ölçülmüş sayılmaz. Bu yüzden üretim için bir sayı uydurmuyoruz. Bölüm sayısı sonradan artırılınca
sıra bozulduğu için üretimde bu ölçüm yapılmalı ve sayı ilk günden tepeye ve büyümeye göre seçilmelidir.

**30 dk watermark.** Kartta geç olaylar en fazla 30 dk gecikiyor ve kayıp sınırı ≤ %1. Deneyde bu sınırı karşılayan tek
süre 30 dk oldu; daha kısası, geç oran iki katına çıkınca kaybı da yaklaşık iki katına çıkarıyor. Watermark sonucun ne zaman
*görüneceğini* değil, pencerenin ne zaman *kesinleşip durumdan silineceğini* belirler (H8). `update` kipi her 10 s'de güncel
sayımları yazdığı için kartın 120 s uyarı hedefi karşılanıyor. Bedeli: Spark 30 dk'lık durumu bellekte tutuyor ve `append`
ile yazılan S3 arşivinde bir pencere en erken 31 dk sonra görünüyor. O yol uyarı için değil, kesin kayıt için.

**Tekilleştirme yok.** Akış işi tekrarları ayıklamıyor: geçerli mesajların 80'i (0,15) ve 61'i (0,30) ikinci kopya ve sayıma
giriyor (+%0,27 / +%0,21). Ortalama sorguları için etkisi ihmal edilebilir (Bölüm 6); sayım için bilinen bir sapma.
`dropDuplicates` watermark içinde 30 dk'lık ek durum demek; kart buna değecek bir doğruluk istemiyor.

**Teslim garantisi.**

- Kafka → Spark → S3 dosya çıktısı: tam bir kez. Spark işlediği ofset aralığını önce checkpoint'e yazıyor, toplu bitince
  `_spark_metadata` günlüğüne işliyor; yeniden açılınca bitmemiş topluyu aynı ofsetlerle tekrar çalıştırıyor (H8, H10).
- Kafka → Spark → MongoDB: en az bir kez + deterministik `_id` ile `replaceOne`; tekrar yazma aynı belgenin üzerine düşüyor.
- Üretici → Kafka: 5 dk'dan uzun broker kesintisinde kayıp var (Bölüm 11, K1). Bu yüzden uçtan uca "tam bir kez" demiyoruz.
