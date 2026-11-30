# Bu sistem nerede kırılır? (Adım 14 · Z11) — TASLAK

Grup **G211210553** · Şablon 3 (IoT). Derleyen: Kişi 2 (Abdurrahman Doğan). Raporun 11. bölümü buradan yazılacak.
Kaynak: her haftanın Tuzak Köşesi tablosu (yönerge: "bu bölümün kaynağıdır") ve gruptaki deneyler.
**Durum sütunu:** 🧪 denendi, kanıtı var · ⏳ deneme planlandı · 📋 tabloda, denenmedi (gerekçesiyle).

## 1. Kırılma tablosu

| # | Kırılma noktası | Tetikleyen ne? | Belirtisi ne — neye bakınca görürsünüz? | Ne yaparsınız? (gerçek sistemde) | Kaynak | Durum |
|---|---|---|---|---|---|---|
| K1 | **Tek Kafka düğümü** (③, ok B ve C) | Broker durur (`docker compose stop kafka`) | Üretici hata vermeden tampona yazmaya devam eder; kesinti **teslim zaman aşımını** (librdkafka `message.timeout.ms`, varsayılan 300 s) aşarsa tampondaki olaylar sessizce düşer. Üretici sayacı ↔ konudaki mesaj sayısı farkına ve olay zamanı dağılımındaki boşluğa bakınca görülür. Akış işi: sürücü günlüğü (Kafka bağlantı hataları) ve mikro-topluların durması. | 3 broker, `replication.factor=3`, `min.insync.replicas=2`; üreticide teslim geri çağrısı (callback) ve hata sayacı; tüketici gecikmesi (lag) için alarm | yönerge Z11 örneği · H10 kapanış slaytı · H10 Tuzak Köşesi | 🧪 K1a/K1b/K1c/K1d |
| K2 | **Servis deposu kesintisi** (⑦, ok D) | MongoDB durur (`docker compose stop mongo`) | Pano okuma hatası gösterir; akış, yazıcı kilidi yenilerken `ServerSelectionTimeoutError` ile **durur** ve kendiliğinden geri gelmez. Pano ekranı + akış sürecinin günlüğü. | Replika kümesi (3 üye, `w: "majority"`, H8 detay §2); akışta yeniden deneme / otomatik yeniden başlatma (orkestratör); uyarı | H8 · Nursima 29 Kas deneyi | 🧪 |
| K3 | **Yazma yarıda kesilir** (⑤⑥, ok F/H) | Spark işi yazarken öldürülür | Çıplak Parquet klasörü okunamaz: `UNABLE_TO_INFER_SCHEMA` (eski içerik kayboldu, yeni içerik tam değil). Delta tablosu sürüm 0 ve 2.988.010 kaydı korudu. Okuma denemesinin hatasına bakınca görülür. | Tablo biçimi (Delta) — atomik commit günlüğü; nesne deposunda rename yok (H4) | H4 §6 · H9 Tuzak Köşesi · Nursima 24 Kas deneyi | 🧪 |
| K4 | **Tepe yük** (③④) | Hız kartın tepe çarpanına çıkar (×8 = 480.000 olay/s) | Mikro-toplu süresi tetikleyici aralığını (10 s / 30 s) aşar, tüketici gecikmesi büyür, uyarı 120 s'yi geçer. Spark UI → Structured Streaming sekmesi (input rate ↔ process rate). | Bölüm sayısını tepe hıza göre baştan seçmek (H10), yürütücü sayısını artırmak; Z1: Kafka ağı 3 kopyayla ≈ 207 MB/s | yönerge Adım 14 · H10 Tuzak Köşesi · Z1 | 📋 (isteğe bağlı deneme: `--hiz` artırma) |
| K5 | **Geç veri watermark'ı aşar** (④) | Geç oranı artar (`--gec-orani 0.5`) ya da gecikme 30 dk'yı geçer | Watermark dışında kalan olaylar sayıma girmez; kayıp kartın %1 sınırını aşabilir. Sayılan ↔ üretilen olay sayısına bakınca görülür. | Watermark'ı uzatmak (bellek/durum maliyeti) ya da geç olayları ayrı bir "düzeltme" toplu işine yönlendirmek | H11 · yönerge Adım 11.4 | 📋 → Kişi 3'ün watermark deneyi buraya bağlanacak |
| K6 | **Ham depolama dolar** (⑤) | Saklama sürer: 744 GB/gün JSON | Tek SeaweedFS hacmi dolar, yazmalar hata verir. Disk doluluk metriğine bakınca görülür. Kitte denenmez (gerçek ölçek gerekir). | Dağıtık nesne deposu; girişte Parquet/tablo biçimine yazmak; yaşam döngüsü kuralıyla eski ham veriyi soğuk katmana taşımak | Z1 §5 (ilk tıkanan bileşen) · H4 | 📋 hesapla gösterildi |
| K7 | **Düşük kardinaliteli anahtarla bölümleme** (③⑥) | Anahtar olarak `bolge` (7 değer) seçilir | 8 bölümden 3'ü boş, en dolu ÷ ortalama **3,44**; tek görev / tek tüketici yetişemez. Spark UI görev süresi dağılımı, bölüm doluluk sayımı. | Anahtar `sensor_id` (1,34) ya da bileşik anahtar (1,23); gerekirse tuzlama (H3, H5) | H3 · H5 §6 · H10 Tuzak Köşesi · Kişi 1 ölçümü | 🧪 (ölçüm) |

> Yönerge: "Hiçbir yerde kırılmaz" cevabı sıfır puan alır. En az üç nokta tabloda (7), denenenler: K1, K2, K3, K7.

## 2. Canlı deney K1 — "Akış çalışırken Kafka durursa?" (30 Kasım 2026, MacBook Air M2, Docker 29.10.1)

Düzen: `kanit/kirilma-deneyi/k1_kafka_durdur.sh` (tek komut). Sayım: `araclar/kisi2_kirilma_say.py` (konuyu baştan okur).
Özet ve grafik: `analiz/kisi2_kirilma_k1.py` → `kanit/kirilma-deneyi/K1_ozet.json`, `kanit/grafikler/kisi2_k1_kafka_kesinti.png`.
Üretici: kit varsayılanı `acks=all`, idempotent. Kayıp ve çiftin temiz sayılması için geç/kirli/tekrar oranları 0.

| Parça | Ne yapıldı | Sonuç (ölçülen) | Kanıt |
|---|---|---|---|
| K1a | 100 olay/s × 240 s; Kafka 60 s durduruldu | Üretici 23.415 · Kafka'da 23.415 · **kayıp 0 · çift 0** | `K1a_sayim.json`, `olaylar.log` |
| K1c | Kafka yeniden başlatıldı, K1a konusu tekrar sayıldı | Yine 23.415 (3 bölümde 7.989 / 6.900 / 8.526): tek broker ve tek kopyada bile **diskteki veri kalıcı** | `K1c_sayim.json` |
| K1b | 100 olay/s × 600 s; Kafka **420 s** durduruldu | Üretici 58.599 · Kafka'da 45.502 · **13.097 olay kayıp (%22,4)** · çift 0 | `K1b_sayim.json`, `K1b_zaman_kutulari.csv` |
| K1d | Akış işi açıkken 100 olay/s × 300 s; Kafka 60 s durduruldu | Akış işi **durmadı**. Bir mikro-toplu 10 s yerine **67,6 s** sürdü. Kesintiye denk gelen pencerelerde ortalama gecikme **35,7 s ve 21,6 s** (normalde 4,6–5,3 s). Akışın saydığı olay 29.421 = üretici 29.421: **kayıp 0** | `K1d_akis.log`, `olaylar_K1d.log` |

**Ne gördük.** Kafka kapanınca üretici yalnız bağlantı hataları yazdı (`Connect ... failed: Connection refused`,
`Failed to resolve 'kafka:29092'`) ve olay üretmeye devam etti. Sayacı K1b'de 58.599'a ulaştı. 13.097 olayın Kafka'ya hiç
ulaşmadığını **hiçbir hata iletisi söylemedi.**

**Neye bakınca gördük.** Üretici sayacını Kafka'daki mesaj sayısıyla karşılaştırınca (ofset aralıkları) ve olayların olay
zamanı dağılımına bakınca. K1b'de olay zamanında 21:41:30–21:43:40 UTC arasında boşluk var (10 s çözünürlükle 130 s).
Kayıp, ortalama üretim hızıyla (97,2 olay/s) 134,8 saniyelik üretime denk geliyor. Boşluğun başı Kafka'nın durduğu an
(21:41:28). Sonu ise Kafka'nın yeniden hazır olmasından (21:48:52) **300 s** öncesiyle uyuşuyor (en fazla 144 s'lik pencere).
300 s, librdkafka'nın `message.timeout.ms` varsayılanı: üretici her olayı en fazla 300 s tamponda tutar, sonra atar.
Kit üreticisi bu atmayı bildiren bir teslim geri çağrısı (callback) kullanmadığı için kayıp sessizdir.

**Neden K1a'da kayıp yok.** 60 s'lik kesinti 300 s'lik sınırdan kısa: olaylar tamponda bekledi, Kafka dönünce gönderildi.
`acks=all` + idempotent üretici yeniden denemelerde çift üretmedi (çift 0).

**Gerçek sistemde ne yapardık.**
1. Kafka'yı tek arıza noktası olmaktan çıkarmak: 3 broker, `replication.factor=3`, `min.insync.replicas=2` (yönerge Z11 örneği, H10).
2. Üreticide teslim geri çağrısı ve hata sayacı: atılan olay bir metrik ve alarm olmalı, sessiz kalmamalı.
3. Zaman aşımını iş kuralına göre seçmek: `message.timeout.ms` / `delivery.timeout.ms` uzatılabilir ama tampon bellekle
   sınırlı (`queue.buffering.max.*`). Uzun kesintide sensör tarafında diske tampon (yerel günlük) gerekir.
4. Kartın kayıp sınırı ≤ %1. Tek broker ile 5 dakikadan uzun bir kesinti bu sınırı aşar: bu deneyde %22,4.

**Akış işi ne yaptı (K1d).** Spark, Kafka'ya ulaşamayınca `TimeoutException: Timed out waiting for a node assignment`
uyarısıyla ofset okumayı yeniden denedi ve beklemeye geçti. Kafka dönünce kaldığı ofsetten devam etti; süreç kapanmadı.
Belirti iki yerde görüldü: sürücü günlüğünde `Current batch is falling behind ... spent 67561 milliseconds` uyarısı ve akış
sorusu 2'nin kendi çıktısında (bölge başına ortalama gecikme), kesinti dakikalarında gecikmenin yaklaşık 7 katına çıkması.
Senaryo kartı uyarının en geç 120 s'de çıkmasını istiyor. 60 s'lik kesinti bu sınırın içinde kaldı. Kesinti ~2 dakikayı
aşarsa uyarı süresi de aşılır; 5 dakikayı aşarsa (K1b) olaylar üreticide kaybolur.

**Deneyde fark edilen ek kırılma (K1a).** Akış işi temiz kurulumda `sensorler` konusu henüz yokken başlatıldığı için Kafka
durdurulmadan önce `UnknownTopicOrPartitionException` ile durdu (`K1a_akis.log`, 21:33:36; üç sorgu da `terminated with error`).
Konu, üretici ilk mesajı yazınca kendiliğinden oluşuyor. Ders: konular hat başlamadan, bölüm sayısı bilinçli seçilerek
oluşturulmalı (H10: "bölüm sayısını baştan seçin"). Bu yüzden akışın Kafka kesintisindeki davranışı ayrı bir parçada (K1d) ölçülüyor.

## 3. Açık işler

- [x] K1a/K1b/K1c çalıştırıldı (30 Kas), sonuçlar `kanit/olcumler.csv`'de (`deney=kirilma`)
- [x] K1d çalıştırıldı (30 Kas): akış durmadı, kayıp 0, gecikme 35,7 s
- [ ] K5 için Kişi 3'ün watermark deney sonuçlarını bağla (iki oran: kart %15 ve 0,3)
- [ ] K4 isteğe bağlı: `--hiz` artırarak Spark UI'da input/process rate ekran görüntüsü
- [ ] Rapor 11. bölüm (en az 2 sayfa)
