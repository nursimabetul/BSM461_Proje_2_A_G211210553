# Mimari ve garanti tablosu (Adım 15 · Z0) — SON HÂL

Grup **G211210553** · Şablon 3 (IoT). Derleyen: Kişi 2 (Abdurrahman Doğan). İlk taslak 20 Kasım (git geçmişinde).
Şema: `kanit/mimari/omurga_son.svg` / `.png` (sunum, yatay) ve `omurga_son_dikey.png` (rapor). Betik: `analiz/kisi2_mimari_son.py`.
Raporun 3. bölümü ve **sunumun ilk slaytı** bu şemadan yapılır.

## 1. Kutular — ürün ve sürüm

Sürümler `docker-compose.yml`, `spark-defaults.conf` ve `araclar/iot_akis_mongo_gereksinimler.txt` dosyalarından.

| # | Kutu (H1 §12 omurgası) | Bizim sistemde | Sürüm | Sorumlu |
|---|---|---|---|---|
| ① | Olay kaynağı | 200 sensör, kart: 60.000 ölçüm/s (tepe ×8). Kitte `araclar/uretici.py --sablon iot` | kit `bsm461-araclar:2` | — |
| ② | Toplama | Kafka üreticisi (librdkafka): `acks=all`, idempotent, teslim zaman aşımı 300 s (varsayılan, K1b'de ölçüldü) | confluent-kafka (kit imajı) | — |
| ③ | Günlük / Kuyruk | Apache Kafka, KRaft (1 broker + controller aynı süreçte). Konu `sensorler`: **3 bölüm, RF=1**, anahtar `sensor_id` | 4.0.0 | Kişi 3 (konu), Kişi 2 (K1) |
| ④ | Akış işleme | Spark Structured Streaming. 1 dk olay zamanı penceresi, **watermark 30 dk**, tetikleme 10 s (konsol/Mongo) · 30 s (S3). Çıktı: MongoDB (`update`) ve S3 Parquet (`append`), checkpoint `s3a://islenmis/_checkpoint/...` | Spark 3.5.3 | Kişi 3, Kişi 1 (Mongo yazıcı) |
| ⑤ | Ham depolama | SeaweedFS (S3 uyumlu). `s3://ham/iot/tarih=…/` JSON Lines (14 dosya, 430,7 MB); işlenmiş Parquet-zstd | 4.48 | Kişi 1 |
| ⑥ | Toplu işleme | Spark (yerel kip) + Delta Lake. Temizle (karantina ayrı Delta tablosu) → `sensorler.csv` ile **BroadcastHashJoin** → topla → yaz. `spark.sql.shuffle.partitions=8` | Spark 3.5.3 · Delta 3.2.1 | Kişi 3 |
| ⑦ | Servis deposu | MongoDB, tek sunucu (standalone). 5 toplu + 2 akış özet koleksiyonu, deterministik `_id` + `replaceOne/upsert`. Kart: p99 ≤ 50 ms; ölçülen en yüksek sorgu p99 2,27 ms (yerel, tek istemci) | 7.0 · PyMongo 4.10.1 | Kişi 1 |
| ⑧ | Sunum | IoT panosu: Python `http.server` (ek kütüphane yok), `localhost:8050`, MongoDB'yi 30 s'de bir okur; toplu + akış görünümü | — | Kişi 1 |

## 2. Garanti tablosu — her ok için üç soru (H3 §10) ve kanıtı

"Kit" bugünkü tek makine kurulumudur; "üretim" gerçek ölçekte olması gerekendir (yönerge Z0).

| Ok | ① Kaç kopya? | ② Sıra garantisi? | ③ Ağ bölünürse / bileşen giderse ne olur? | Kanıt |
|---|---|---|---|---|
| **A** kaynak → toplama | 1. Üretici gönderemediğini tamponda tutar | ❌ Sensörler arası sıra yok; olayların %15'i en fazla 30 dk geç (kart) | Tampon taşarsa ya da 300 s dolarsa olay düşer (bkz. B) | `veri_sozlugu.md` (441 s geç örnek) |
| **B** toplama → Kafka | **Kit 1** (RF=1) · üretim RF=3, `min.insync.replicas=2` | ✅ Yalnız **bölüm içinde**, anahtar `sensor_id` → bir sensörün olayları sıralı. Bölümler arası genel sıra yok | Broker giderse üretici **hata vermeden** bekler. 60 s kesintide kayıp 0, çift 0 (idempotent). 420 s kesintide **13.097 olay (%22,4) sessizce kayboldu**: 300 s teslim zaman aşımı | K1a, K1b (`kirilma-deneyi/`) |
| **C** Kafka → akış | — (okuma). Kafka verisi diskte: yeniden başlatmada 23.415 mesaj korundu | ✅ Bölüm içinde ofset sırası. **Olay zamanı sırası değil** → watermark | Kafka giderse akış **durmaz**, bekler: bir mikro-toplu 67,6 s sürdü, gecikme ~5 s → 35,7 s; kayıp 0. Konu yokken başlatılırsa akış `UnknownTopicOrPartitionException` ile durur | K1c, K1d, K1a_akis.log |
| **D** akış → MongoDB | **Kit 1** (standalone, `w=1, j=True`) · üretim 3 üyeli replika kümesi, `w: "majority"` (H8 detay §2) | ❌ Pencere sonuçları `update` kipinde **güncellenebilir**; 30 dk watermark dolmadan kesin değildir | MongoDB giderse akış `ServerSelectionTimeoutError` ile **durur**, kendiliğinden dönmez; elle aynı checkpoint ile başlatıldı, içerik aynı (425 belge / 8.812 olay) | Nursima, 29 Kas (`iot_akis_yeniden_baslatma_kesinti_notu.md`) |
| **E** MongoDB → pano | — (okuma, 30 s'de bir) | ❌ Gerekmez; pano son değeri gösterir | Pano hata gösterir; MongoDB dönünce yenilemeyle toparlanır | `iot_pano_mongo_kesinti.png`, `..._toparlanma.png` |
| **F** toplama → S3 (ham) | **Kit 1** (tek SeaweedFS, tek Docker hacmi; hacim kalıcılıktır, kopya değil) · üretim 3 kopya / silme kodlaması | ❌ Gerekmez: `tarih=` bölümü, sıra olay zamanından kurulur | Yazma durur. Nesne deposunda atomik rename yok (H4) → yarım yazma görünür olabilir (bkz. G/H) | Z1 §5, `veri_kararlari.md` |
| **G** S3 → toplu | — (okuma) | ❌ Gerekmez | İş başarısız olur, ham veri durduğu için baştan hesaplanır. Yazarken kesilirse: **çıplak Parquet okunamaz** (`UNABLE_TO_INFER_SCHEMA`), **Delta sürüm 0 korunur** (2.988.010 kayıt) | Nursima, 24 Kas (Z7) |
| **H** toplu → MongoDB | Kit 1 (standalone) | ❌ | Deterministik `_id` + tam değer upsert: tekrar aktarımda belge artışı 0. Yeni koşu `aktif_toplu` işaretçisi tek yazmayla değişir; yarıda kalan aktarım eski koşuyu bozmaz (tasarım; kesinti altında denenmedi) | `mongo_veri_modeli.md`, `iot_mongo_aktarim_*.json` |
| **I** akış → S3 (Parquet) | Kit 1 | ❌ Pencere bitince (`append`) bir kez yazılır | Yeniden başlatmada aynı checkpoint'ten devam: tamamlanmış toplular yeniden yazılmadı, yeni veri işlendi | Zeynep, 1 Ara (`s3_restart_testi.png`; ham kayıt bekleniyor) |

**Teslim garantisi (uçtan uca).** Kafka → Spark: checkpoint'teki ofsetlerle **en az bir kez**. Spark → MongoDB: en az bir kez +
deterministik anahtarla idempotent upsert → servis belgesinde **etkin olarak bir kez**. Spark → S3: checkpoint + dosya kaynağı
günlüğü (`append`) ile yeniden yazma yok. Üretici → Kafka: idempotent üretici çift üretmez, ama **5 dakikadan uzun Kafka kesintisinde
kayıp olur** (K1b). Bu yüzden hattın bütünü için "tam bir kez" iddia etmiyoruz. Kaynaktaki tekrar eden olaylar (%0,20) akışta
tekilleştirilmiyor; etkisi Kişi 1'in tekrar deneyinde ölçüldü.

## 3. Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken

| Sadeleştirme | Kitte | Üretimde | Bu sistemde neden önemli (kanıt) |
|---|---|---|---|
| Kafka düğüm sayısı | 1 broker + controller aynı süreçte | ≥ 3 broker, 3 controller (KRaft çoğunluğu) | K1b: tek broker 7 dk kapalı → %22,4 kayıp |
| Kafka kopya | RF=1 | RF=3, `min.insync.replicas=2`, unclean leader election kapalı | Disk arızası = veri kaybı; K1c yalnız disk sağlamsa korur |
| Kafka bölüm sayısı | 3 (kit varsayılanı) | tepe 480.000 olay/s'ye göre hesaplanır; sonradan artırmak anahtar→bölüm eşlemesini bozar (H10) | Bölüm sayısı tüketici paralelliğinin üst sınırı |
| Üretici hata bildirimi | teslim geri çağrısı yok | geri çağrı + "atılan olay" metriği ve alarmı | K1b'de kayıp hiçbir iletiyle görünmedi |
| Nesne deposu | tek SeaweedFS, tek hacim, kopya yok | çok düğüm, 3 kopya / silme kodlaması, metadata çoğaltması | Z1: 65,5 TB arşiv tek diske sığmaz |
| Spark | yerel kip, tek makine | küme (YARN/Kubernetes), dinamik yürütücü, akış için otomatik yeniden başlatma | D okunda akış elle başlatıldı |
| MongoDB | standalone, `w=1` | 3 üyeli replika kümesi, `w: "majority"`; gerekirse hash'lenmiş shard anahtarı | MongoDB kesintisinde akış durdu (K2) |
| Güvenlik | kimlik doğrulama/şifreleme kapalı, pano yalnız 127.0.0.1 | TLS + kimlik doğrulama, gizli anahtar yönetimi | Veri kişisel değil (KVKK notu) ama altyapı açık bırakılmaz |
| Yedek | yok (Docker hacmi) | kopyadan ayrı, geri yüklemesi denenmiş yedek | H3 vakası (GitLab 2017): kopya, yanlışlıkla silmeye karşı korumaz |
