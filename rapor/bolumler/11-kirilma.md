# 11. Bu sistem nerede kırılır? (Z11)

## Ne yaptık?

Her haftanın Tuzak Köşesi tablosundan ve kendi ölçümlerimizden yedi kırılma noktası çıkardık (Tablo 11.1). Beşini kitte
gerçekten denedik. Ayrıntılı kayıtlar: `kanit/kirilma_noktalari.md`, `kanit/kirilma-deneyi/`, `kanit/akis-deneyi/`.

Table: Tablo 11.1 — Kırılma noktaları. "denendi" = kitte gerçekten denendi, kanıtı depoda.

| # | Kırılma noktası | Tetikleyen | Belirti — neye bakınca görülür | Ne yaparız | Kaynak |
|----------|-------------|-----------|-------------------------------|-------------------------|----------|
| K1 denendi | Tek Kafka düğümü | Broker durur | Üretici hata vermeden bekler; 5 dk'yı aşan kesintide olaylar sessizce düşer. Üretici sayacı ↔ konudaki mesaj sayısı, olay zamanı dağılımındaki boşluk | 3 broker, RF=3, `min.insync.replicas=2`; üreticide teslim geri çağrısı ve alarm | H10, yönerge Z11 |
| K2 denendi | Servis deposu kesintisi | MongoDB durur | Pano hata gösterir; akış `ServerSelectionTimeoutError` ile durur, kendiliğinden dönmez | Replika kümesi, `w: majority`; akışa otomatik yeniden başlatma | H8 |
| K3 denendi | Yazma yarıda kesilir | Spark işi yazarken öldürülür | Çıplak Parquet klasörü okunamaz (`UNABLE_TO_INFER_SCHEMA`); Delta sürüm 0'ı korur | Tablo biçimi (atomik commit günlüğü) | H4 §6, H9 |
| K4 | Tepe yük | Hız ×8 (480.000 olay/s) | Mikro-toplu süresi tetikleyiciyi aşar, gecikme 120 s'yi geçer. Spark UI: girdi hızı ↔ işleme hızı | Bölüm sayısını tepeye göre seçmek, yürütücü eklemek | H10, Bölüm 4 |
| K5 denendi | Geç veri watermark'ı aşar | Watermark kısa ya da geç oranı yüksek | 20 dk watermark ile %4,5 (0,15) ve %8,5 (0,3) olay sayılmaz; kart sınırı %1 | Watermark'ı en büyük gecikmeye (30 dk) göre seçmek; bedeli durum belleği | H11, Bölüm 8 |
| K6 | Ham depolama dolar | 744 GB/gün JSON | Tek SeaweedFS hacmi dolar, yazmalar hata verir | Dağıtık nesne deposu, girişte Parquet, yaşam döngüsü kuralı | H4, Bölüm 4 |
| K7 denendi | Düşük çeşitlilikli bölüm anahtarı | Anahtar `bolge` (7 değer) | 8 bölümün 3'ü boş, en dolu ÷ ortalama 3,44 | Anahtar `sensor_id` (1,34) ya da bileşik anahtar (1,23) | H3, H5 §6 |

### Canlı deney K1: Kafka durunca ne olur?

**Düzen.** 30 Kasım 2026, MacBook Air M2. Tek komut: `kanit/kirilma-deneyi/k1_kafka_durdur.sh`. Üretici kit varsayılanıyla
(`acks=all`, idempotent) 100 olay/s gönderdi. Kayıp ve çiftin temiz sayılması için geç, kirli ve tekrar oranları 0'dı.
Konudaki mesajları baştan okuyup üretici sayacıyla karşılaştırdık (`araclar/kisi2_kirilma_say.py`).

Table: Tablo 11.2 — K1 deneyinin sonuçları. Kaynak: `kanit/kirilma-deneyi/*_sayim.json`, `K1_ozet.json`.

| Parça | Ne yaptık | Üretici | Kafka'da | Kayıp | Çift |
|--------|----------------------------------------|------------|----------------|--------------|--------|
| K1a | Kafka 60 s kapalı | 23.415 | 23.415 | 0 | 0 |
| K1c | Kafka yeniden başlatıldı, konu tekrar sayıldı | 23.415 | 23.415 | 0 | 0 |
| K1b | Kafka 420 s kapalı | 58.599 | 45.502 | **13.097 (%22,4)** | 0 |
| K1d | Akış işi açıkken Kafka 60 s kapalı | 29.421 | akış saydı: 29.421 | 0 | — |

![Şekil 11.1 — Kafka'ya ulaşan olayların olay zamanına göre dağılımı. Üstte 60 s kesinti, altta 420 s kesinti. Kaynak: `kanit/grafikler/kisi2_k1_kafka_kesinti.png`](../kanit/grafikler/kisi2_k1_kafka_kesinti.png){width=16cm}

**Ne gördük?** Kafka kapanınca üretici yalnız bağlantı hataları yazdı (`Connection refused`, `Failed to resolve 'kafka:29092'`)
ve olay üretmeye devam etti. 60 s'lik kesintide hiçbir olay kaybolmadı: olaylar tamponda bekledi, Kafka dönünce gönderildi,
idempotent üretici çift yazmadı. 420 s'lik kesintide sayaç 58.599'a ulaştı, ama 13.097 olay Kafka'ya hiç ulaşmadı ve **bunu
hiçbir hata iletisi söylemedi.** Kafka yeniden başlatıldığında diskteki 23.415 mesajın hepsi duruyordu: tek broker ve tek
kopyada bile veri disk sağlam olduğu sürece kalıcı. Akış işi kesintide durmadı. Kafka'ya ulaşamayınca `TimeoutException`
uyarısıyla bekledi, Kafka dönünce kaldığı ofsetten devam etti. Bir mikro-toplu 10 s yerine 67,6 s sürdü. Akış sorusu 2'nin
kendi ölçtüğü ortalama gecikme kesinti dakikalarında 4,6–5,3 s'den 35,7 s ve 21,6 s'ye çıktı.

**Neye bakınca gördük?** Kaybı üretici sayacını konudaki mesaj sayısıyla karşılaştırınca ve olay zamanı dağılımına bakınca
gördük. K1b'de olay zamanında 21:41:30–21:43:40 UTC arasında boşluk var (Şekil 11.1). Kayıp, 97,2 olay/s üretim hızıyla
134,8 saniyelik üretime denk geliyor. Boşluğun başı Kafka'nın durduğu an. Sonu, Kafka'nın yeniden hazır olmasından **300 s**
öncesiyle uyuşuyor. 300 s, üreticinin kullandığı librdkafka kütüphanesinin teslim zaman aşımı (`message.timeout.ms`)
varsayılanı: üretici bir olayı en fazla 300 s tamponda tutar, sonra atar. Kit üreticisi teslim geri çağrısı kullanmadığı için
atma sessizdir. Akıştaki gecikmeyi sürücü günlüğündeki `Current batch is falling behind ... spent 67561 milliseconds`
uyarısında ve akış sorusunun kendi gecikme sütununda gördük.

**Gerçek sistemde ne yapardık?** (1) Kafka'yı tek arıza noktası olmaktan çıkarırdık: 3 broker, RF=3, `min.insync.replicas=2`.
(2) Üreticiye teslim geri çağrısı ve "atılan olay" metriği eklerdik; kayıp sessiz değil alarmlı olurdu. (3) Teslim zaman
aşımını iş kuralına göre seçerdik. Uzatmak mümkün ama tampon bellekle sınırlı; uzun kesinti için sensör tarafında diske
yazan bir tampon gerekir. Kartın kayıp sınırı ≤ %1. Tek broker ile 5 dakikayı aşan bir kesinti bu sınırı aşıyor.

**Deneyde fark edilen ek kırılma.** Temiz kurulumda akış işini `sensorler` konusu henüz yokken başlattığımızda, Kafka
durdurulmadan önce `UnknownTopicOrPartitionException` ile durdu (`K1a_akis.log`). Konu üretici ilk mesajı yazınca kendiliğinden
oluşuyor ve bölüm sayısı varsayılan kalıyor. Konular hat başlamadan, bölüm sayısı bilinçli seçilerek oluşturulmalı (H10).

### Diğer denenen kırılmalar

**K2, MongoDB kesintisi** (Nursima, 29 Kasım). MongoDB durdurulunca pano hata gösterdi, MongoDB dönünce yenilemeyle toparlandı.
Akış işi ise durdu ve kendiliğinden geri gelmedi. Aynı checkpoint ile elle başlatılınca içerik korundu: 425 belge, 8.812 olay,
kimlikler ve içerik aynı. Neye bakınca: pano ekranı ve akış sürecinin günlüğü (`kanit/iot_pano_mongo_kesinti.png`,
`akis_mongo_kesinti_hatasi.png`).

**K3, yazma yarıda kesilir** (Nursima, 24 Kasım). Milyonlarca satırlık yazma sürerken iş öldürüldü. Delta tablosu sürüm 0'ı
ve 2.988.010 kaydı korudu. Çıplak Parquet klasörü okunamadı (`UNABLE_TO_INFER_SCHEMA`). Neye bakınca: yazma sonrası okuma
denemesinin hatası (`kanit/olcumler/iot_atomik_*_kontrol.json`). Ayrıntı Bölüm 5'te.

**K5, geç veri** (Bölüm 8). Watermark 30 dk'dan kısa seçildiğinde kartın %1 sınırı aşılıyor: 20 dk'da %4,5 / %8,5, 5 dk'da
%11,7 / %22,8 olay sayılmadı.
