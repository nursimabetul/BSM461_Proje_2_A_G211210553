# 3. Mimari (Z0)

## Ne yaptık?

Dersin omurga şemasındaki (H1 §12) sekiz kutunun her birine kitte çalışan ürünü ve sürümünü yerleştirdik (Şekil 3.1).
Ham veri iki yoldan akıyor. Sıcak yolda olaylar Kafka'dan Spark Structured Streaming'e, oradan MongoDB'ye ve panoya gidiyor.
Soğuk yolda aynı olaylar S3'te (SeaweedFS) ham hâlde saklanıyor, Spark toplu işiyle temizlenip Delta tablosuna yazılıyor
ve özetleri yine MongoDB'ye aktarılıyor.

![Şekil 3.1 — Doldurulmuş omurga şeması. Harfler Tablo 3.1'deki okları gösterir. Kaynak: `kanit/mimari/omurga_son.svg`](../kanit/mimari/omurga_son_dikey.png){width=15.5cm}

Table: Tablo 3.1 — Garanti tablosu: her ok için üç soru (H3 §10) ve kanıtı. "Kit" bugünkü tek makine kurulumu, "üretim" gerçek ölçekte olması gereken.

| Ok | Kaç kopya? | Sıra garantisi? | Bileşen giderse / ağ bölünürse | Kanıt |
|--------------|-------------------|--------------------|---------------------------------|--------------|
| A kaynak → üretici | 1; üretici tamponda tutar | Yok; %15 olay ≤ 30 dk geç | 300 s dolarsa olay düşer | Bölüm 2 (geç örnek) |
| B üretici → Kafka | Kit 1 · üretim RF=3, `min.insync.replicas=2` | Yalnız bölüm içinde (anahtar `sensor_id`) | 60 s kesinti: kayıp 0. 420 s kesinti: 13.097 olay (%22,4) **sessizce** kayıp | K1a, K1b (Bölüm 11) |
| C Kafka → akış | Okuma; veri diskte kalıcı | Bölüm içinde ofset sırası; olay zamanı sırası değil | Akış durmaz, bekler; gecikme ~5 s → 35,7 s; kayıp 0 | K1c, K1d |
| D akış → MongoDB | Kit 1 (`w=1`) · üretim 3 üyeli replika, `w: majority` | Yok; `update` kipinde sonuç 30 dk güncellenebilir | Akış hata verip durur, elle yeniden başlatıldı, içerik aynı | K2 (Bölüm 11) |
| E MongoDB → pano | Okuma (30 s) | Gerekmez | Pano hata gösterir, dönünce toparlanır | K2 |
| F üretici → S3 ham | Kit 1 (tek hacim) · üretim 3 kopya | Gerekmez (`tarih=` bölümü) | Yazma durur; nesne deposunda atomik rename yok (H4) | Bölüm 5 |
| G S3 → toplu | Okuma | Gerekmez | Ham veri durduğu için baştan hesaplanır | Bölüm 7 |
| H toplu → MongoDB | Kit 1 | Gerekmez | Deterministik `_id` + upsert: tekrar aktarımda belge artışı 0 | Bölüm 9 |
| I akış → S3 Parquet | Kit 1 | Pencere bitince bir kez (`append`) | Zorla yeniden başlatma: kayıp 0, çift 0 | Bölüm 8 |

## Neden böyle yaptık?

**Uçtan uca teslim garantisi.** Kafka'dan Spark'a okuma, checkpoint'teki ofsetlerle en az bir kez yapılıyor. S3 dosya çıktısı,
checkpoint ile dosya günlüğü (`_spark_metadata`) birlikte çalıştığı için tam bir kez; bunu zorla yeniden başlatma deneyinde
ölçtük (Bölüm 8). MongoDB'ye yazma en az bir kez, ama deterministik anahtarla üzerine yazıldığı için servis belgesinde etkin
olarak bir kez. Üretici idempotent olduğu için Kafka'ya çift yazmıyor. Ancak Kafka 5 dakikadan uzun kapalı kalırsa olaylar
üreticide kayboluyor (K1b). Bu yüzden hattın bütünü için "tam bir kez" demiyoruz.

**Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken.**

Table: Tablo 3.2 — Sadeleştirmeler. Son sütun bu sistemde neden önemli olduğunu gösteren kanıt.

| Kitte | Üretimde | Neden (kanıt) |
|----------------------------|------------------------------------|------------------------------------|
| 1 Kafka broker, RF=1 | ≥ 3 broker, RF=3, `min.insync.replicas=2`, 3 KRaft controller | K1b: tek broker 7 dk kapalı → %22,4 kayıp |
| 3 Kafka bölümü (varsayılan) | Tepe 480.000 olay/s'ye göre hesap | Bölüm sayısı tüketici paralelliğinin üst sınırı (Bölüm 8) |
| Üreticide teslim geri çağrısı yok | Geri çağrı + atılan olay metriği ve alarmı | K1b'de kayıp hiçbir iletiyle görünmedi |
| Tek SeaweedFS düğümü, kopya yok | Çok düğüm, 3 kopya / silme kodlaması | 3 yıllık arşiv 65,5 TB, tek diske sığmaz (Bölüm 4) |
| Spark yerel kip | Küme, akış için otomatik yeniden başlatma | MongoDB kesintisinde akış elle başlatıldı (K2) |
| MongoDB tek sunucu, `w=1` | 3 üyeli replika kümesi, `w: majority` | K2 |
| Kimlik doğrulama ve şifreleme kapalı | TLS + kimlik doğrulama | Veri kişisel değil (Bölüm 10), altyapı yine açık bırakılmaz |
| Yedek yok | Kopyadan ayrı, geri yüklemesi denenmiş yedek | H3 vakası: kopya, yanlışlıkla silmeye karşı korumaz |
