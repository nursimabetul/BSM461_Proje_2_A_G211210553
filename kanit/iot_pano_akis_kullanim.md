# IoT panosu: akis sonuclari (29 Kasim 2026 guncellemesi)

Bu not `iot_pano_kullanim.md` dosyasindaki 24 Kasim toplu pano notuna
ektir. Toplu gorunum korunmustur; bu surumde akis gorunumu de eklenmistir.

## Baslatma

`araclar/iot_pano.py`, `araclar/iot_mongo_sorgu_olcumu.py` ve proje
kokundeki `compose.iot-pano.yml` kullanilir. Pano imaji, mevcut PyMongo
iceren `bsm461-araclar:2`'dir; ek bir grafik kutuphanesi/CDN gerekmez.

```powershell
docker compose --profile servis up -d
docker compose -f docker-compose.yml -f compose.iot-pano.yml --profile servis --profile iot-pano up -d iot-pano
```

Kod dosyasi degistirildiyse pano Python sureci yeni kodu yuklemelidir:

```powershell
docker compose -f docker-compose.yml -f compose.iot-pano.yml restart iot-pano
```

Adres: http://localhost:8050. Tarayicida gerekirse Ctrl+F5 yapilir.
`Toplu sonuclar` ve `Akis sonuclari` dugmeleri gorunumleri degistirir.

Akis yazicisinin calistirilmasi ve PyMongo kurulumu
`akis_mongo_baglanti_notu.md` dosyasindadir. Pano yaziciyi veya ureticiyi
kendiliginden baslatmaz. Yalnizca panoyu acmak Kafka olayi uretmez.

## Veri kaynagi

- Toplu: `servis_meta/aktif_toplu` ile secilen bes sonuc koleksiyonu.
- Akis: `akis_meta/aktif_akis` icindeki `akis_id` ile filtrelenen
  `akis_bolgesel_olay_gecikme` ve `akis_bolgesel_sensor_olcumleri`.
- Akis kaynagi: Kafka `sensorler` -> Kisi 3'un iki Spark sorgusu ->
  `is/iot_akis_mongo.py` upsert sink'i -> MongoDB `bsm461_iot` -> pano.
- Uretici veya Kisi 3'un S3 append ciktisi pano icin degistirilmemistir.
- Pano API'leri `/health`, `/api/toplu`, `/api/akis` salt okunurdur.

## Akis gorunumu ve anlamlari

1. Pencere secimi: `En yeni pencere`, yeni veri geldikce en yeni olay-zamani
   penceresini secer. Belirli bir gecmis pencere secilirse o pencere korunur.
2. Bolge secimi: tum bolgeler veya tek bolge. Kart/grafik/tablolarda ayni
   pencere ve bolge secimi uygulanir.
3. Sorgu 1: bolgesel gecerli olay sayisi grafigi ve ortalama gecikme tablosu.
   Gecikme, Spark isleme zamani - olay zamani farkidir; MongoDB sorgu suresi
   veya alarm uretim suresi degildir. Gec veri ve kesinti/yeniden baslatma
   nedeniyle buyuyebilir.
4. Sorgu 2: bolgesel sicaklik (C), nem (%) ve titresim ortalamalari; olay
   sayisi ve ortalamalari iceren tablo. Titresim icin fiziksel birim
   varsayilmamistir. Nem ekseni yuzde 0-100'dur.
5. Pencereler 60 saniye, watermark 30 dakika; sonuclar `update` modundadir.
   Gec olaylarla degisebildigi icin **guncellenebilir**, kesinlesmemis
   sonuclar olarak isaretlenir. Yeni sonuc toplam degere eklenmez; pencerenin
   son degeri gosterilir.
6. Iki sorgu ayri mikro-batch'lerde ilerler; kisa sureli sayim farki olabilir.
   Iki sorgu ayni olaylarin farkli ozetleridir; olay toplamlari toplanmaz.

## Yenileme, kaynak zamanlari ve hata gorunumu

- Secili sekmenin API'si sayfa acilisinda ve her 30 saniyede bir okunur.
  `Simdi yenile` elle ayni okumayi baslatir. Suren okuma varken yeni bir
  okuma baslatilmaz; sekme degisirse onceki okuma bitince secili gorunum okunur.
- Pencere zamani UTC'dir. Kaynak/okuma/yazma tarihleri tarayicinin saat
  dilimi bilgisiyle gosterilir; ornek ekranlarda GMT+3'tur.
- `Son veri yazimi`, MongoDB'deki sonuc belgelerinin yazim zamanidir.
  `Son MongoDB okumasi` ve `Tarayicida goruntuleme` ekran yenilenme zamanidir.
  Ekranin yenilenmesi, yeni Kafka olayi geldigini tek basina kanitlamaz.
- `Yazici sinyali`, son yazici lease'inin gecerliligine dayanir. Bir sure
  gecikmeli degisebilir; yeni veri varligi icin pencere ve son veri yazimina
  da bakilmalidir. Pano eski sonuc gosterirken bu zamanlari gizlemez.
- MongoDB okuma hatasinda hata mesaji gosterilir; onceki goruntu varsa
  tutulur ve guncel kabul edilmemesi acikca belirtilir.
- Henuz akis sonucu yoksa uydurma sayilar yerine veri bekleme mesaji vardir.
- Grafik listeleri sorgu basina son 2000 belgeyle sinirlidir; sinirlanma
  bilgisi altta yazilir. Kaynak bolumundeki birikim toplamlari tum akis
  kimligini kapsar. Secili pencere karti yalnizca secili pencereyi kapsar.

## 29 Kasim kullanici bilgisayarinda gozlenen kontroller

- API baglantisi ilk kontrolde iki sorgu icin 226'sar ozet ve 5871'er
  pencere olay toplami dondurdu. Sonuc turu `guncellenebilir`, yazici
  sinyali acik, pencere 60 saniye ve watermark 30 dakika olarak goruldu.
- Arayuzde 19:28-19:29 UTC penceresinde 7 bolge ve 567 olay goruldu.
  Bolgesel sayim, gecikme, sicaklik, nem ve titresim gorunumleri incelendi.
- Ardindan uretici `--hiz 50 --sure 60` ile calistirildi. Terminal
  **2944 asil olay** bildirdi. Tekrar gonderimler bu sayacta ayrica artmaz;
  kirli olaylar Spark'ta elenir. Bu sayac islenen gecerli olay toplamiyla
  ayni metrik degildir.
- Kullanici tarayicida yenile dugmesine basmadan beklediginde en yeni
  pencere 20:14-20:15 UTC'ye ilerledi; secili pencere sayimi 37 oldu.
  Bu, onceki pencerenin 567 sayisinin 37'ye dustugu anlamina gelmez;
  yeni bir olay-zamani penceresi secilmistir.
- Son kaynak ekraninda her sorgu icin **425 ozet belge ve 8812 biriken
  olay**, secili pencere icin her iki sorguda 37 olay goruldu.
  Son veri yazimi 23:14:15 GMT+3, MongoDB okumasi 23:18:34 GMT+3 idi.
- Bu sayilar birer gozlem anidir. Yeni veri geldikce degisebilir.
- Otomatik yenileme kullanici gozlemi ve ekran goruntusuyle dogrulandi;
  bagimsiz yuk altinda uctan uca gecikme veya uretim SLA'si olculmedi.

## Kanit dosyalari

- `kanit/iot_pano_akis_guncelleme.png`: yeni pencere ve olay sayisi.
- `kanit/iot_pano_akis_olcumler.png`: sicaklik ve nem grafikleri.
- `kanit/iot_pano_akis_kaynak.png`: kaynak, kosu, birikim ve zaman bilgileri.
- `araclar/iot_pano_akis_kanit.py`: API'nin sayim/alanlarini kontrol edip
  `kanit/olcumler/iot_pano_akis_kanit_<kosu>.json/.csv` kaydeder.
  Gercek kontrol sonucu olusturulan JSON'dan alinmalidir; kullanim notu
  betigin calistirilmasinin yerine gecmez.

Ortak yeniden baslatma ve servis kesintisi testleri 10. adimdir. Rapor
teslimi ve ortak olcum tablosunun son guncellemesi 11. adimda toparlanir.
