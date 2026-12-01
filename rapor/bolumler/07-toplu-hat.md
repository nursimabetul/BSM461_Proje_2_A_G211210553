# 7. Toplu işleme hattı (Z5)

## Ne yaptık?

Toplu iş (`is/toplu_is.py`) dört adımda çalışıyor:

1. **Oku.** Ham JSON'u açık şemayla, tüm alanları metin olarak okur. Bozuk satır `_corrupt_record` alanına düşer, iş durmaz.
2. **Ayır.** Her kayda bir hata nedeni listesi yazılır (`BOZUK_JSON`, `EKSIK_ALAN`, `GECERSIZ_SICAKLIK/NEM/TITRESIM/ZAMAN`,
   `TEKRAR_KAYIT`). Nedeni olan 11.990 kayıt karantina tablosuna (`s3a://tablolar/iot_kirli`), kalan 2.988.010 kayıt tür
   dönüşümüyle temiz tabloya gider (Bölüm 10, Tablo 10.1).
3. **Yaz.** Temiz veri `tarih` ile bölümlenmiş Delta tablosu olarak yazılır (`s3a://tablolar/iot`, Bölüm 5).
4. **Sor.** İki toplu soru Delta tablosundan okunur. Soru 1 temiz olayları 200 satırlık sensör boyut tablosuyla
   (`sensorler.csv`) birleştirip modele ve kurulum yılına göre anomali oranını, soru 2 bölge × saat ortalamalarını hesaplar.
   Sonuçlar Bölüm 10'da (Şekil 10.1, 10.2), servis katmanına aktarımı Bölüm 9'da.

**Fiziksel plan.** Soru 1'in son planını (`isFinalPlan=true`, `kanit/explain-batch1.txt`) okuduk:

- Delta'nın Parquet dosyalarından yalnız 3 sütun okunuyor ve filtre dosyaya itiliyor (`PushedFilters: [IsNotNull(sensor_id)]`).
- Birleştirme `BroadcastHashJoin ... BuildRight`: 200 satırlık (~1 MiB) boyut tablosu her göreve kopyalanıyor, büyük tablo
  karıştırılmıyor (shuffle yok).
- Gruplama iki aşamalı. Her görev önce kendi içinde modele göre kısmi toplam alıyor (`HashAggregate`, kısmi). Ağa yalnız
  80 satır (4,4 KiB) çıkıyor, son toplama 5 satıra (5 model) iniyor. 80 = 16 giriş görevi × 5 model.
- AQE, 8 karıştırma bölümünü küçük veri için birleştiriyor (`AQEShuffleRead`).
- Sıralama için ikinci bir `Exchange rangepartitioning` var.

**Spark UI.** Ham veriyi okuyan aşama 16 görevle çalıştı. Her görev 29,2 MiB ve yaklaşık 213.000 kayıt okudu, 2–3 s sürdü
(`Stages-tasks.png`). Ardından gelen karıştırma aşaması 8 görevle (`spark.sql.shuffle.partitions=8`) 113,1 MiB okudu (Şekil 7.1).

![Şekil 7.1 — Toplu işin Spark UI aşama listesi: 16 görevlik okuma, 8 görevlik karıştırma. Açıklama ve gönderim zamanı sütunları kırpıldı. Kaynak: `kanit/Spark UI Ekran Görüntüleri/Completed-stages.png` (Kişi 3)](../gorseller/spark_ui_asamalar.png){width=15cm}

**Karıştırma bölüm sayısı: 8 mi, 16 mı?** Kişi 3 iki toplu soruyu 8 ve 16 karıştırma bölümüyle üçer kez koştu (Tablo 7.1).

Table: Tablo 7.1 — `spark.sql.shuffle.partitions` karşılaştırması: iki toplu sorunun toplam süresi (s), 3 koşu. Kaynak: `kanit/partition_deneyleri_2.png` (Kişi 3; yalnız ekran görüntüsü).

| Bölüm sayısı | Koşu 1 | Koşu 2 | Koşu 3 | En iyi | Ortanca | Ortalama |
|---------------|---------|---------|---------|---------|----------|-----------|
| 8 | 5,96 | 5,64 | 5,55 | 5,55 | 5,64 | 5,72 |
| 16 | 6,34 | 6,58 | 7,04 | 6,34 | 6,58 | 6,65 |

Bu ölçümün ham konsol kaydı depoda yok, yalnız tablonun ekran görüntüsü var. Ayrıca ısınma koşusu ayrı raporlanmamış. Bu
nedenle sonucu yön olarak kullanıyoruz, kesin fark olarak değil.

## Neden böyle yaptık?

**Karantina, silme değil.** Kusurlu kaydı silmek iz bırakmaz. Ayrı tabloda neden etiketiyle tutmak, hangi kuralın kaç kayıt
yakaladığını sonradan saymayı ve kural yanlışsa geri almayı sağlıyor.

**Yayın birleştirme (broadcast).** Boyut tablosu 200 satır. İki tarafı da anahtara göre karıştırmak, 3 milyon satırı ağdan
geçirmek demek. Küçük tarafı her göreve kopyalamak bunu tamamen ortadan kaldırıyor (H5). Spark bunu kendisi seçti; tablo
yayın eşiğinin (10 MB) altında (H6).

**Kısmi toplama.** Karıştırmanın maliyeti ağdan geçen veriyle orantılı. Kısmi toplama, MapReduce'taki birleştiricinin
(combiner) karşılığıdır (H5): 2,99 milyon satır yerine 80 satır karıştırılıyor. Sayım ve toplam gönderildiği için
birleştirici ortalamayı bozmuyor; oran en sonda hesaplanıyor.

**8 bölüm.** Karıştırılan veri birkaç KiB ile 113 MiB arasında; 16 bölümde her bölüme ortalama yaklaşık 7 MiB veri düşüyor ve
görev sayısı iki katına çıkıyor. Bu boyutta işin süresini veri değil görev başlatma ve toplama yükü belirliyor. Ölçüm de bu
yönde: 8 bölüm en iyi koşuda 0,79 s, ortancada 0,94 s daha kısa. Gerçek ölçekte (Bölüm 4) karıştırma hacmi büyüdükçe bölüm
sayısını görev başına bir HDFS bloğu (128 MB) mertebesinde veri düşecek şekilde yeniden seçmek gerekir (H5); AQE bu ayarı
küçük veri için zaten aşağı çekiyor.
