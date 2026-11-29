# IoT akışı: yeniden başlatma ve MongoDB kesinti testi

Tarih: 29 Kasım 2026. Akış kimliği: `G211210553_mongo_v1`.

## Test koşulları

Kafka → Spark → MongoDB → pano hattı yerel Docker ortamında çalıştırıldı.
Üçüncü kişinin iki pencere sorgusu, ayrı MongoDB yazıcısında kullanıldı.
Pencereler 60 saniye, watermark 30 dakikadır; sonuçlar güncellenebilir.
Testler sırasında üretici çalıştırılmadı. Her koleksiyonda başlangıçta
425 pencere–bölge özeti ve 8.812 olay toplamı vardı.
Bu iki koleksiyon aynı olayların farklı özetlerini içerir; toplamları birbirine eklenmez.

## 1. Akışı yeniden başlatma

1. Kontrol betiği çalıştırıldı; tüm alan, anahtar, kimlik ve tekrar yazım kontrolleri geçti.
2. İki koleksiyonun bu akışa ait tüm belgeleri `_id` sırasıyla
   `olcumler/iot_yeniden_baslatma_once.json` dosyasına kaydedildi.
3. Akış Ctrl+C ile durduruldu. Konteynerde süreç kalmadığı `ps` ile kontrol edildi.
4. İlk başlatma denemesi, önceki 90 saniyelik yazıcı kilidinin süresi dolmadığından
   reddedildi. Kilit veya checkpoint silinmedi; süre beklendikten sonra aynı komutla başlatıldı.
5. İki sorgu hazır duruma geldi. Kontrol betiği tekrar başarılı oldu.
6. Belge sayıları, kimlikleri ve içerikleri başlangıç kopyasıyla karşılaştırıldı.
   `batch_id` ve `yazim_zamani` karşılaştırma dışında bırakıldı; diğer alanlar korundu.

| Koleksiyon | Önce belge / olay | Sonra belge / olay | Karşılaştırılan içerik |
|---|---|---|---|
| akis_bolgesel_olay_gecikme | 425 / 8812 | 425 / 8812 | Aynı |
| akis_bolgesel_sensor_olcumleri | 425 / 8812 | 425 / 8812 | Aynı |

Kanıtlar:

- `olcumler/iot_akis_mongo_kontrol_20261129T203019Z_fbafee50.json` ve `.csv`: test öncesi kontrol.
- `olcumler/iot_akis_mongo_kontrol_20261129T203543Z_e660fbda.json` ve `.csv`: yeniden başlatma sonrası kontrol.
- `olcumler/iot_yeniden_baslatma_once.json`: ilk belge kopyası.
- `olcumler/iot_yeniden_baslatma_sonra.json`: yeniden başlatma sonrası belge kopyası.
- `olcumler/iot_yeniden_baslatma_karsilastirma.json`: iki koleksiyonda da `true`.
- `akis_yeniden_baslatma_kontrol.png`: karşılaştırma ekranı.

## 2. MongoDB kesintisi ve toparlanma

1. `docker compose stop mongo` ile servis durduruldu.
2. Panoda “Şimdi yenile” seçildi. MongoDB okuma hatası görünür oldu.
3. Akış, yazıcı kilidi yenilemesi sırasında `ServerSelectionTimeoutError` ile durdu.
   Son temizlikte kilidi silme girişimi de MongoDB kapalı olduğundan hata verdi.
4. `docker compose start mongo` ile servis açıldı. `mongosh` ping sonucu `{ ok: 1 }` oldu.
5. Panoda “Şimdi yenile” seçilince grafikler geri geldi.
6. Akış sürecinin kalmadığı doğrulandı; aynı checkpoint ile elle yeniden başlatıldı.
7. Kontrol betiği başarılı oldu. İki koleksiyonda da 425 belge ve 8.812 olay vardı.
8. Belgeler ilk kopyayla aynı kuralla karşılaştırıldı; tüm karşılaştırılan içerikler aynıydı.

Kanıtlar:

- `iot_pano_mongo_kesinti.png`: panonun bağlantı hatası.
- `iot_pano_mongo_toparlanma.png`: servis açıldıktan sonra panonun veri okuması.
- `akis_mongo_kesinti_hatasi.png`: akışın hata ile durması.
- `olcumler/iot_akis_mongo_kontrol_20261129T204708Z_f703a0ab.json` ve `.csv`: toparlanma kontrolü.
- `olcumler/iot_mongo_kesinti_sonra.json`: son belge kopyası.
- `olcumler/iot_mongo_kesinti_karsilastirma.json`: iki koleksiyonda da `true`.
- `akis_mongo_kesinti_kontrol.png`: içerik karşılaştırması.

## Teslim garantisi ve testin sınırları

Spark checkpoint, sorgunun Kafka ilerlemesini ve pencere durumunu korur.
MongoDB yazıcısı akış, sorgu, pencere ve bölgeden türetilen sabit `_id` ile
özetin tam değerini upsert eder; tekrar çalıştırmada sayacı artırmaz.
Bu, aynı pencere özetinin yeniden yazılmasına karşı idempotent bir sink tasarımıdır.
Yazıcı ayrıca dolu batch sonuçlarını iki kez yazarak belge artışı olmadığını ve
geri okunan alanların aynı kaldığını kontrol eder.

`foreachBatch` yeniden çalışabilir; işleme yaklaşımı at-least-once ve idempotent
sonuç yazımıdır. İki ayrı sorgunun MongoDB güncellemeleri ortak bir atomik işlem
değildir. Bu deney uçtan uca exactly-once teslim garantisini kanıtlamaz.
Üreticinin bilerek gönderdiği tekrar olaylar, sink tekrar yazımından farklıdır;
bu akışta iş kuralı olarak tekilleştirilmedikleri için sayıma girebilir.

Bu testte yeni olay üretilmeden mevcut özetlerin yeniden başlatma ve servis
kesintisi sonrasında korunduğu doğrulandı. Yazma ortasında yeni olaylarla kesinti,
Kafka ofsetleri üzerinden tüm olayların mutabakatı ve üretim yükünde gecikme bu
testin kapsamına alınmadı. Geç veri ve S3 teslim deneylerinin kanıtları ayrıca değerlendirilir.

Pano MongoDB açılınca bir sonraki başarılı okumada toparlandı. Akış kendiliğinden
toparlanmadı; elle yeniden başlatıldı. Yazıcı kilidinin süresi dolmadan yeniden
başlatma reddedilebilir. Otomatik yeniden deneme veya süreç gözetmeni bu testte yoktur.

## Tekrar çalıştırma komutları

Akışı başlatma (birinci PowerShell):

```powershell
docker compose exec spark spark-submit is/iot_akis_mongo.py
```

Kontrol ve servis komutları (ikinci PowerShell):

```powershell
docker compose exec araclar python araclar/iot_akis_mongo_kontrol.py
docker compose exec spark bash -lc "ps -eo pid,args | grep '[i]ot_akis_mongo.py' || true"
docker compose stop mongo
docker compose start mongo
docker compose exec mongo mongosh --quiet --eval "db.runCommand({ ping: 1 })"
```

Mevcut checkpoint ve deney belgeleri silinmez. Spark konteyneri yeniden oluşturulursa
`araclar/iot_akis_mongo_gereksinimler.txt` içindeki bağımlılıklar yeniden kurulmalıdır.
