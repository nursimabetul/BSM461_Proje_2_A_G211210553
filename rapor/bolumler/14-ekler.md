```{=openxml}
<w:p><w:r><w:br w:type="page"/></w:r></w:p>
```

# Ekler

## Ek A. Ortam kanıtı

Ölçümler birden fazla makinede yapıldı. Kişi 1 ve Kişi 3'ün ölçümleri Windows dizüstü bilgisayarlarda, Docker Desktop'ta;
kayıtlı ölçüm ortamı Docker 29.9.2, Docker'a ayrılan 8 çekirdek ve 16,65 GB bellek (`kanit/olcum_ortami.txt`). Kişi 2'nin
kırılma ve akış deneyleri MacBook Air M2'de, Docker ile. Her iki makinede kit doğrulaması geçti (Şekil A.1, A.2).

![Şekil A.1 — Windows makinesinde kit doğrulaması: Kafka, S3, DuckDB, Spark → S3, Delta zaman yolculuğu, Spark → Kafka. Kaynak: `kanit/ortam.png`](../kanit/ortam.png){width=15.5cm}

![Şekil A.2 — MacBook Air M2'de kit doğrulaması. Kaynak: `kanit/ortam-mac.png`](../kanit/ortam-mac.png){width=16cm}

## Ek B. Veri sözlüğü

Table: Tablo B.1 — Olay kaydı (`sensorler` konusu ve `s3://ham/iot/tarih=…/`, JSON Lines). Aralıklar Kafka'dan okunan 20 mesajlık örnekten. Kaynak: `kanit/veri_sozlugu.md`.

| Alan | Tip | Anlam | Örnek | Gözlenen aralık |
|------------------|---------------------|-------------------------------------|--------------------------|----------------|
| `olay_zamani` | metin, ISO-8601 UTC | Ölçümün sensörde alındığı an (olay zamanı) | `2026-11-14T19:04:24.941Z` | — |
| `sensor_id` | metin, `sensor-NNN` | Sensör kimliği; Kafka anahtarı; join anahtarı | `sensor-062` | 200 değer (toplu veri) |
| `bolge` | metin | Sensörün bölgesi | `Güneydoğu` | 7 bölge |
| `sicaklik` | ondalık, 2 basamak | Sıcaklık (°C varsayıldı) | `30.14` | 11,35 – 31,44 |
| `nem` | ondalık, 1 basamak | Bağıl nem (% varsayıldı) | `44.5` | 40,7 – 63,3 |
| `titresim` | ondalık, 3 basamak | Titreşim genliği (birimsiz) | `0.229` | 0,134 – 0,273 |

Kit alanların birimini tanımlamıyor; °C ve % değer aralığından çıkarılan varsayımdır. Mesaj boyutu 137–147 bayt (20 mesaj,
ortalama 142,1 bayt); toplu dosyada 143,57 bayt/kayıt (satır sonu dahil).

Table: Tablo B.2 — Boyut tablosu `s3://ham/boyut/iot/sensorler.csv` (200 satır). Kaynak: `kanit/veri_sozlugu.md`.

| Alan | Tip | Anlam | Değerler |
|-------------------|-------------|-------------------------|---------------------------------------------------|
| `sensor_id` | metin | Join anahtarı | 200 benzersiz |
| `bolge` | metin | Sensörün bölgesi | 7 bölge |
| `model` | metin | Sensör modeli | KM-5 (61), TX-100 (44), SN-10 (36), SN-12 (35), TX-200 (24) |
| `kurulum_yili` | tam sayı | Kurulum yılı | 2018–2025 (yıl başına 22–29 sensör) |

## Ek C. Kanıt dizini

| Konu | Dosyalar |
|------------------------------|-------------------------------------------------------------------------------------------|
| Bütün ölçümler (tek tablo) | `kanit/olcumler.csv` — her satırda deney, metrik, tekrar, değer, birim ve kaynak dosya |
| Biçim, dosya, Delta (Bölüm 5) | `kanit/olcumler/iot_bicim_*`, `iot_dosya_birlestirme.*`, `iot_delta_zaman_yolculugu_*`, `iot_atomik_*` |
| Bölümleme (Bölüm 6) | `kanit/olcumler/iot_dagilim_*`, `iot_tarih_dagilimi.*`, `iot_tekrar_etkisi.*`, `kanit/veri_kararlari.md` |
| Toplu hat (Bölüm 7) | `is/toplu_is.py`, `kanit/explain-batch1.txt`, `kanit/Spark UI Ekran Görüntüleri/`, `kanit/partition_deneyleri_2.png`, `kanit/bolum-deneyi/` |
| Akış hattı (Bölüm 8) | `is/akis_iskelet.py`, `kanit/akis_deneyleri_kisi2.md`, `kanit/akis-deneyi/`, `kanit/ham çıktı kanıtlar/` |
| Servis ve pano (Bölüm 9) | `kanit/mongo_veri_modeli.md`, `kanit/olcumler/iot_mongo_sorgu_*`, `kanit/iot_pano_*` |
| Kırılma (Bölüm 11) | `kanit/kirilma_noktalari.md`, `kanit/kirilma-deneyi/` |
