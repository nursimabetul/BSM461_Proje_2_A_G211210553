# 2. Özet

**Sistem.** 200 sensörden gelen sıcaklık, nem ve titreşim ölçümleri. Senaryo kartı: ortalama 60.000, tepede 480.000 olay/s;
olayların %15'i 30 dk'ya kadar geç; uyarı en geç 120 s; kayıp en çok %1; servis p99 en çok 50 ms.

**Sorular.**

- Akış 1: Her 1 dakikalık olay zamanı penceresinde bölgelerdeki ortalama sıcaklık, nem ve titreşim nedir?
- Akış 2: Her 1 dakikalık pencerede bölgelere göre geçerli olay sayısı ve olay zamanı ile işleme zamanı arasındaki ortalama
  gecikme nedir?
- Toplu 1: 14 günlük veride sensör modeline ve kurulum yılına göre anomali oranı nasıl değişiyor?
- Toplu 2: Bölgelerin 24 saatlik sıcaklık ve nem deseni nasıl; gece–gündüz farkı en yüksek bölge hangisi?

**Ne kurduk.** Kafka 4.0 (3 bölüm, anahtar `sensor_id`) → Spark Structured Streaming (1 dk pencere, 30 dk watermark) →
MongoDB ve S3. Toplu yol: S3'teki ham JSON → Spark (karantina, temizleme) → Delta tablosu (Parquet-zstd) → iki toplu soru
→ MongoDB → pano. Hepsi tek makinede Docker kitiyle çalışıyor; kitte tek kopya olan her parçanın üretimdeki karşılığını
garanti tablosunda yazdık (Bölüm 3).

**En önemli üç bulgu.**

1. **Kart koşullarını yalnız 30 dk watermark karşılıyor.** 5 dk'lık watermark geçerli olayların %11,7'sini, 20 dk'lık
   %4,5'ini sayım dışı bıraktı; 30 dk hiçbirini. Uyarı süresi ise `update` kipiyle korunuyor (Bölüm 8).
2. **Tek Kafka düğümü sessizce veri kaybettiriyor.** 60 s'lik kesintide kayıp 0; 420 s'lik kesintide 13.097 olay (%22,4)
   hiçbir hata iletisi olmadan kayboldu (Bölüm 11).
3. **Biçim ve tablo biçimi en ucuz kazanç.** Parquet-zstd, JSON'dan 12 kat küçük ve aynı sorguda 5,7 kat hızlı. Yarıda
   kesilen yazmada Delta tablosu sağlam kaldı, çıplak Parquet klasörü okunamaz oldu (Bölüm 5).
