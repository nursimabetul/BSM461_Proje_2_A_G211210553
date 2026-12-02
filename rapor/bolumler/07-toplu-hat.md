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

![Şekil 7.1 — Toplu işin Spark UI aşama listesi: 16 görevlik okuma, 8 görevlik karıştırma. Açıklama ve gönderim zamanı sütunları kırpıldı. Kaynak: `kanit/Spark UI Ekran Görüntüleri/Completed-stages.png` (Zeynep)](../gorseller/spark_ui_asamalar.png){width=15cm}

**Karıştırma bölüm sayısı: 8 mi, 16 mı?** Zeynep iki toplu soruyu 8 ve 16 karıştırma bölümüyle üçer kez koştu. Bu ölçümün
ham kaydı yalnız bir ekran görüntüsüydü ve ısınma koşusu ayrı değildi. Bu yüzden deneyi kayıtlı olarak yeniden yaptık
(`kanit/bolum-deneyi/k5_bolum_deneyi.sh`): aynı iki sorgu, her koşu yeni bir Spark oturumunda, önce bir ısınma sonra bir ölçüm;
üç tur, sıra tur tur değişerek (8,16 · 16,8 · 8,16). Veri aynı üreticiyle ve grup koduyla MacBook Air M2'de yeniden üretildi
(Docker'a 8 çekirdek, 7,24 GB bellek); temiz tabloda 2.987.991 kayıt var, grubun tablosundan 19 kayıt az. On iki koşunun
hepsi aynı sonucu verdi (sonuç özeti tek).

Table: Tablo 7.1 — `spark.sql.shuffle.partitions` karşılaştırması: iki toplu sorunun toplam süresi (s). Kaynak: `kanit/partition_deneyleri_2.png` (Zeynep, yalnız ekran görüntüsü); `kanit/bolum-deneyi/K5_20261201T202415/kosular.jsonl`, `olcumler.csv` (deney=bolum).

| Ölçüm | Bölüm | Koşu 1 | Koşu 2 | Koşu 3 | En iyi | Ortanca | Görev (toplu 1 + 2) |
|-------------------|--------|--------|--------|--------|--------|----------|------------------|
| Zeynep (Windows) | 8 | 5,96 | 5,64 | 5,55 | 5,55 | 5,64 | — |
| Zeynep (Windows) | 16 | 6,34 | 6,58 | 7,04 | 6,34 | 6,58 | — |
| Kayıtlı tekrar (Mac) | 8 | 3,67 | 4,04 | 4,06 | 3,67 | 4,04 | 126 + 181 |
| Kayıtlı tekrar (Mac) | 16 | 3,77 | 3,47 | 3,67 | 3,47 | 3,67 | 126 + 181 |

İki ölçüm ters yönde çıktı: Zeynep'in ölçümünde 8 bölüm ortancada 0,94 s önde, kayıtlı tekrarda 16 bölüm 0,38 s önde. Aynı ayarın
koşuları arasındaki fark da 0,4 s'ye varıyor. Görev sayısı ise iki ayarda birebir aynı (126 + 181). Yani bu veri boyutunda
ayar planı değiştirmiyor: AQE küçük karıştırma bölümlerini zaten birleştiriyor (`AQEShuffleRead`), 8 de 16 da aynı sayıda
göreve iniyor. Süre farkı, koşular arasındaki doğal oynamadan büyük değil.

## Neden böyle yaptık?

**Karantina, silme değil.** Kusurlu kaydı silmek iz bırakmaz. Ayrı tabloda neden etiketiyle tutmak, hangi kuralın kaç kayıt
yakaladığını sonradan saymayı ve kural yanlışsa geri almayı sağlıyor.

**Yayın birleştirme (broadcast).** Boyut tablosu 200 satır. İki tarafı da anahtara göre karıştırmak, 3 milyon satırı ağdan
geçirmek demek. Küçük tarafı her göreve kopyalamak bunu tamamen ortadan kaldırıyor (H5). Spark bunu kendisi seçti; tablo
yayın eşiğinin (10 MB) altında (H6).

**Kısmi toplama.** Karıştırmanın maliyeti ağdan geçen veriyle orantılı. Kısmi toplama, MapReduce'taki birleştiricinin
(combiner) karşılığıdır (H5): 2,99 milyon satır yerine 80 satır karıştırılıyor. Sayım ve toplam gönderildiği için
birleştirici ortalamayı bozmuyor; oran en sonda hesaplanıyor.

**8 bölüm.** Ölçüme göre bu veri boyutunda 8 ile 16 arasında anlamlı fark yok, çünkü AQE açıkken ikisi de aynı görev sayısına
iniyor. 8'i koruduk: kitin varsayılanı ve Docker'a ayrılan çekirdek sayısına eşit. Ayarın önemi AQE kapalıyken ya da
karıştırılan veri büyüdüğünde ortaya çıkar. Gerçek ölçekte (Bölüm 4) bölüm sayısını görev başına bir HDFS bloğu (128 MB)
mertebesinde veri düşecek şekilde yeniden seçmek gerekir (H5). Deneyden çıkan ders: tek bir ekran görüntüsündeki
0,9 s'lik fark, kayıtlı ve dönüşümlü sırayla tekrarlanınca tersine döndü. Bu yüzden karar yalnız süreye değil, planı açıklayan
bir göstergeye (görev sayısı) de dayanıyor. Ölçüm düzeni (en az üç koşu, en iyi ve ortanca, ısınma ayrı) H1'den.
