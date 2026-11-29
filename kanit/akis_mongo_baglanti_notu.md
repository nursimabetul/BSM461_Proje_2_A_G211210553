# IoT akis sonuclari -> MongoDB (Adim 8 / Z6-Z8 baglantisi)

## Kullanilan ekip kodu

Kaynak `is/akis_iskelet.py`, `2720972` guncellemesiyle alinan Kisi 3
kodudur. Normalize UTF-8/LF SHA-256:
`c8ad1c177f606f89ce9820a0b2029c1e639d0a337340e7a7cade7cf8ecdce885`.

`is/iot_akis_mongo.py` icindeki `kur_sorgular`, ayni Kafka okuma,
JSON ayrisma, gecerli olay filtreleri ve iki aggregation ifadesini
kullanir. Bu alti DataFrame ifadesinin AST'leri hazirlikta karsilastirildi.
Kaynak ekip dosyasi degistirilmedi. Baglanti betigi, ekip dosyasi daha sonra
degisirse hash kontrolunde durur; yeni mantik once incelenmelidir.

Iki soru:

1. Bolge ve bir dakikalik olay-zamani penceresinde gecerli olay sayisi ve
   Spark isleme zamani - olay zamani ortalama gecikmesi.
2. Ayni pencere/bolgede olay sayisi, sicaklik, nem ve titresim ortalamalari.

Soru degisikligi veya watermark deneyi yapilmadi. Mevcut ekip sorgularinda
duplicate olay tekillestirme yoktur; baglanti bunu gizlice eklemez.

## Cikti ve checkpoint

- Kafka topic: `sensorler`, sunucu `kafka:29092`.
- Bir dakikalik pencere, 30 dakika watermark, 10 saniye tetikleme.
- MongoDB: `bsm461_iot` veritabani;
  `akis_bolgesel_olay_gecikme` ve `akis_bolgesel_sensor_olcumleri`.
- Mongo cikti modu `update`: degisen pencerelerin tam yeni degerleri yazilir.
  Sonuclar **guncellenebilir**, watermark sonrasi kesinlesmis sonuc degildir.
- Kaynak betigin S3 `append` modu, kendi path/checkpoint'leriyle korunur.
- Mongo checkpoint:
  `s3a://islenmis/_checkpoint/iot_mongo/G211210553_mongo_v1/<sorgu>`.
- `startingOffsets=latest` yalnizca yeni checkpoint baslangicina uygulanir;
  ayni checkpoint ile yeniden baslatma kaydedilen ofsetlerden devam eder.
- Bir checkpoint silindiginde ayni Mongo akis kimligiyle sifirdan baslamak
  desteklenmez. Yeni deney/semantik icin yeni `--akis-kimligi` kullanilir.

## Anahtar, upsert ve sinirlar

Dogal anahtar `(akis_id, sorgu, pencere_baslangic, pencere_bitis, bolge)`;
SHA-256'dan deterministik `_id` olusturulur. Zamanlar UTC BSON tarihidir.
Koleksiyon icinde `(akis_id, pencere_baslangic, pencere_bitis, bolge)`
benzersiz indeksi bulunur.

Bir pencerenin sayisi 10'dan 15'e cikarsa MongoDB'ye 15 yazilir; onceki
10'a 15 eklenmez. `replaceOne + upsert` ayni belgeyi yeniler. Her dolu batch
ayni icerikle iki kez gercekten yazilir ve iki yazma da geri okunarak
Spark sonucuyla alan alan karsilastirilir. Ikinci yazmada belge artisi ve
yeni upsert olusmasi hata sayilir.

Ilk denemede, `modified_count` icin kosulsuz sifir beklentisi nedeniyle
baglanti durdu. Kontrol duzeltildi: MongoDB'nin alan sirasi davranisiyla
karismamasi icin `_id` basta ve diger alanlar kararli sirada gonderilir.
Belge sayisi, upsert sayisi ve iki geri okumanin gercek degerleri basari
kosuludur; `modified_count` gozlem olarak ayrica kaydedilir. Iki sorgunun
hesabi veya checkpoint'i degistirilmedi; veriler silinmedi.

`foreachBatch` dis sink yazimi MongoDB ile ortak transaction degildir.
Tek yazici lease'i, deterministic anahtar ve tam-deger upsert, yeniden
yazimda servis belge cogalmasini onlemeye yoneliktir. Kafka'daki gercek
duplicate olaylarin business sonucu etkisi ayridir. Uc uca exactly-once
garantisi veya kayipsiz Kafka teslimi yalnizca bu kontrolle iddia edilmez.
Yerel MongoDB standalone'dur; `w=1,j=True`, replika/quorum garantisi degildir.
Iki sorgu ayri mikro-batch'lerle ilerler; koleksiyonlar arasi ortak atomik
snapshot veya transaction yoktur.

## Kurulum ve calistirma

Temel kit ve servis deposu acik olmali:

```powershell
docker compose --profile servis up -d
docker compose exec spark python3 -m pip install -r /kit/araclar/iot_akis_mongo_gereksinimler.txt
docker compose exec spark spark-submit is/iot_akis_mongo.py
```

PyMongo kurulumu mevcut Spark konteynerine yapilir; konteyner yeniden
olusturulursa kurulum komutu yeniden calistirilmalidir. Normal stop/start
veya ayni konteynerin restart'i ile bu konteynerin paketleri silinmez.

`AKIS HAZIR` goruldukten sonra ayri PowerShell'de, proje klasorunden:

```powershell
docker compose exec araclar python araclar/uretici.py --grup G211210553 --sablon iot --hiz 50 --sure 120
```

Bu terminalde bildirilen 29 Kasim denemesi **5.869 olay**dir; bu sayi
uretici terminalinin bildirimidir. Gecerli olay filtresi, duplicate'lar,
baslangic ofseti ve watermark etkileri incelenmeden bunu MongoDB ozet
belge sayisi veya kayipsiz islenen olay sayisi yerine kullanmayin.

Uretici kodu ayrica incelendi: `gonderilen += 1`, her asil olay icin bir
kez calisir. `tekrar_orani` kosuluyla ikinci `p.produce(...)` yapildiginda
sayac ikinci kez artirilmaz. Dolayisiyla terminaldeki sayac ek tekrar
gonderimlerini kapsamaz. Spark ise zorunlu alani eksik/null kayitlari
eler, kalan duplicate olaylari da sayar. Terminal sayaci ve gecerli
pencere toplami ayni metrik degildir. Uretici sayaci, delivery callback
ile broker'a yazilmis tum mesajlarin bagimsiz sayimi da degildir.

Bu calismada MongoDB'deki iki sorgunun her birinde pencere olay toplami
**5.871** olculdu. Ek tekrarlarin ve elenen kirli olaylarin tek tek bu
kosudaki sayilari ayrica olculmedi; net +2 fark icin uydurma bir
tekrar/kirli kayit dagilimi verilmez. Bu sayilardan kayip orani veya
uc uca exactly-once sonucu cikarilmaz.

Akis calisirken MongoDB salt-okunur kontrolu:

```powershell
docker compose exec araclar python araclar/iot_akis_mongo_kontrol.py
```

Kontrol iki kararlı okuma alir, pencere/bolge anahtarlarini ve iki sorgunun
olay sayimlarini karsilastirir; tekrar yazim kanitlarini kontrol eder ve
JSON/CSV olusturur. Kontrol calistirilmadan sonucunun gectigi varsayilmaz.

## Kanitlar ve sonraki adim

- `kanit/akis_mongo_aktarim.png`: iki sorgunun MongoDB yazma ciktilari.
- `kanit/olcumler/iot_akis_mongo_<akis_id>_<sorgu>_son.json`: son dolu
  batch'in yazim ve tekrar kontrolu (akis calisirken yenilenir).
- `kanit/olcumler/iot_akis_mongo_kontrol_<kosu>.json/.csv`: bagimsiz kontrol.
- MongoDB `akis_yazma_kanit`: akis/sorgu/batch bazinda kalici yazma kanitlari.

## Bagimsiz MongoDB kontrol sonucu

`iot_akis_mongo_kontrol_20261129T194255Z_a94f245c.json/.csv`:

- Iki koleksiyonun her birinde **226 pencere-bolge ozeti**.
- Iki sorgunun her birinde pencere olay toplami **5.871**.
- Pencere-bolge anahtarlari tekil ve deterministik kimlikler dogru.
- Pencereler 60 saniye; belgeler guncellenebilir sonuc olarak isaretli.
- Dolu batch'lerin gercek ikinci-yazim testlerinde belge artisi sifir;
  Spark'tan gelen alanlar MongoDB'den geri okunarak dogrulanmis.
- Iki sorgunun pencere anahtarlari ve pencere bazinda sayimlari ayni.
- Salt-okunur kontrolun tum maddeleri basarili.

Bu gozlem anindaki **226 belge**, 226 ham olay demek degildir. Iki sorgu
ayni olaylarin farkli ozetleridir; 5.871 + 5.871 toplanip farkli olay
sayisi gibi sunulmaz. Sonraki veri geldikce sayilar degisebilir.
Panoya canli akis baglama 9. adimdir; bu not onu tamamlanmis saymaz.
