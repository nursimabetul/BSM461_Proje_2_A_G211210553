# 5. Depolama: biçim, nesne deposu, tablo biçimi (Z2, Z4, Z7)

## Ne yaptık?

**Dosya biçimi (Z2).** 3.000.000 kayıtlık ham veriyi (14 JSON Lines dosyası) aynı kayıtlarla üç kodekle Parquet'e yazdık ve
aynı sorguyu (bölgeye göre ortalama sıcaklık ve nem) her biçimde bir ısınma ve üç ölçüm koşusuyla çalıştırdık (Tablo 5.1).

Table: Tablo 5.1 — Biçim ve kodek ölçümü (Spark 3.5.3, 8 bölüm). Süreler 3 koşunun ortalaması. Kaynak: `kanit/olcumler/iot_bicim_olcumu.json`, `iot_bicim_tekrarlar.csv`.

| Biçim | Boyut | JSON'a oran | Sorgu (s) | Koşular (s) |
|-----------------------|-------------------|--------------|------------|-------------------------|
| JSON (ham) | 430,7 MB | 1,000 | 2,105 | 2,102 · 2,028 · 2,185 |
| Parquet-snappy | 46,3 MB | 0,108 | 0,379 | 0,367 · 0,363 · 0,407 |
| Parquet-zstd | 34,6 MB | 0,080 | 0,367 | 0,353 · 0,347 · 0,402 |
| Parquet-gzip | 33,8 MB | 0,079 | 0,399 | 0,395 · 0,353 · 0,449 |

Parquet planında Spark yalnız sorgunun üç sütununu okuyor (`ReadSchema: struct<bolge, sicaklik, nem>`) ve filtreyi dosyaya
itiyor (`PushedFilters: [IsNotNull(sicaklik)]`, `kanit/olcumler/parquet-zstd-explain.txt`). JSON'da aynı alanlar görünse de
satır biçimi olduğu için her satırın tamamı okunup çözülüyor.

**Nesne deposu (Z4).** Ham veri `s3://ham/iot/tarih=YYYY-MM-DD/` altında, gün başına bir dosya (14 dosya, ortalama 30,8 MB).
Parquet deneyinde 8 dosya (ortalama 4,3 MB) oluştu. Küçük dosya etkisini ölçmek için aynı veriyi 2 dosyaya birleştirdik ve
3.000.000 kaydın korunduğunu `EXCEPT ALL` ile doğruladık: ortalama dosya 4,3 MB → 18,9 MB, sorgu 0,510 s → 0,645 s.

**Tablo biçimi (Z7).** Temiz veriyi Delta tablosu olarak yazdık (sürüm 0: 2.988.010 kayıt). Ayrı bir deney tablosuna ikinci
bir yazma (213.440 kayıtlık yeni gün) ekledik. `DESCRIBE HISTORY` iki sürümü gösterdi, `versionAsOf 0` ile eski hâli okuduk
(sürüm 1: 3.201.450 kayıt). Ardından milyonlarca satırlık yazmayı yarıda kestik: Delta tablosu sürüm 0'ı ve 2.988.010 kaydı
korudu, aynı kesintiye uğrayan çıplak Parquet klasörü ise `UNABLE_TO_INFER_SCHEMA` hatasıyla okunamadı
(`kanit/olcumler/iot_atomik_*`).

## Neden böyle yaptık?

**Parquet-zstd.** JSON'a göre 12 kat küçük ve aynı sorgu 5,7 kat hızlı. Kazancın kaynağı sütunlu düzen: Parquet yalnız istenen
sütunları ve satır gruplarını okuyor (H2). gzip zstd'den yalnız %2 daha küçük ve tek koşuluk yazması en kısa (3,85 s;
zstd 4,62 s, snappy 7,31 s), ama sorgu ortalaması en yavaşı. snappy ise zstd'den %34 büyük ve sorguda öne geçmedi. Üç koşu
kodekler arasında kesin bir hız sıralaması kanıtlamaz; karar boyut ve okuma dengesine göre verildi. Düz gzip'li tek büyük
dosya bölünemediği için tek görevle okunur (H2); Parquet'te sıkıştırma sayfa düzeyinde olduğu için bu sorun yok.

**`tarih=` dizin düzeni.** Sorguların çoğu tarih aralığıyla çalışıyor; klasör düzeni bölüm budaması sağlıyor. Nesne deposunda
"klasör" yoktur, önek listelemesi vardır ve listeleme her nesne için bir istek demektir (H4). Bu yüzden dosya sayısı önemli.
Birleştirme denememizde dosya sayısı 8'den 2'ye inince sorgu hızlanmadı: 8 dosya 8 görev demek, 2 dosya ise 8 çekirdekten
yalnız 2'sini çalıştırıyor. Dosyalar zaten MB düzeyinde olduğu için küçük dosya sorunu yaşamıyoruz; birleştirmeyi gerçek
ölçekte, saatlik binlerce küçük dosyada uygularız.

**Tablo biçimi olmasaydı.** Nesne deposunda atomik rename yok (H4). Çıplak Parquet'e yazan bir iş yarıda kalırsa okuyucu yarım
dosyaları görüyor ya da klasörü hiç okuyamıyor; deneyde ikincisi oldu. Delta, işlemi commit günlüğüne tek bir dosya yazarak
kesinleştiriyor. Günlüğe girmemiş dosyaları okuyucu görmüyor. Zaman yolculuğu da aynı günlükten geliyor.
