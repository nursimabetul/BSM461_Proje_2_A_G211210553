# 9. Servis katmanı ve pano (Z6, Z9)

## Ne yaptık?

**Servis deposu: MongoDB 7.0** (Nursima). 3 milyon ham olay MongoDB'ye kopyalanmıyor; ham, temiz ve karantina verisi
S3/Delta'da kalıyor. MongoDB'ye yalnız hazır sonuçlar yazılıyor:

- Toplu: beş sonuç koleksiyonu (model anomali oranı, model ve kurulum yılına göre sensör ortalaması, bölge × saat deseni,
  bölge gece–gündüz farkı), toplam 193 özet belge.
- Akış: iki koleksiyon (bölgesel olay sayısı ve gecikme, bölgesel ölçüm ortalamaları); Spark'ın iki akış sorgusu
  `is/iot_akis_mongo.py` ile pencere başına bir belgeye upsert ediyor.

Her belgenin `_id`'si koşu kimliği ile doğal anahtardan (ör. `model`, `bolge`+`saat`) türetiliyor. Aynı koşu yeniden
aktarılırsa belge sayısı artmıyor. Toplu sonuçlar tamamen yazılıp sayımları doğrulandıktan sonra `servis_meta` içindeki
`aktif_toplu` işaretçisi tek yazmayla yeni koşuyu gösteriyor; pano her yenilemede bu kimliği bir kez alıp tüm sorgularını o
kimlikle yapıyor (`kanit/mongo_veri_modeli.md`).

**Erişim desenleri ve ölçüm.** Panonun yaptığı yedi sorguyu tek istemciyle, tur başına 20 ısınma ve 1.000 zamanlı tekrarla,
3 tur koştuk (sorgu başına 3.000 örnek). Süre sorgunun kurulmasını, ağı, sunucuyu ve sonuçların çözülmesini kapsıyor.

Table: Tablo 9.1 — Servis sorguları ve ölçülen gecikme (3 tur × 1.000 tekrar; birleşik). Hata 0; bütün sorgular indeksle (IXSCAN ya da `_id`) çalıştı. Kaynak: `kanit/olcumler/iot_mongo_sorgu_20261124T185641Z_25024778*.json`, `olcumler.csv` (deney=mongo_sorgu).

| Sorgu | İndeks | p50 (ms) | p99 (ms) | Hedef |
|-----------------------------------|--------------------------------------|----------|----------|----------|
| Aktif koşu işaretçisi | `_id` | 0,34 | 0,83 | 50 ms |
| Model anomali sıralaması | `(kosu_id, anomali_orani↓, model)` | 0,38 | 0,89 | 50 ms |
| Model sensör ortalaması | `(kosu_id, model)` | 0,37 | 0,91 | 50 ms |
| Kurulum yılı karşılaştırması | `(kosu_id, kurulum_yili)` | 0,37 | 0,91 | 50 ms |
| Seçili bölgenin 24 saati | `(kosu_id, bolge, saat)` | 0,43 | 1,01 | 50 ms |
| Tüm bölgelerin saatlik deseni | `(kosu_id, bolge, saat)` | 1,02 | 2,27 | 50 ms |
| Gece–gündüz karşılaştırması | `(kosu_id, bolge)` | 0,41 | 1,04 | 50 ms |

**Pano** (Nursima, `araclar/iot_pano.py`, `localhost:8050`). Python ile yazılmış, yalnız MongoDB'yi okuyan bir web sayfası.
"Toplu sonuçlar" ve "Akış sonuçları" olmak üzere iki görünümü var ve açık sekmeyi 30 saniyede bir yeniden okuyor (Şekil 9.1).
Akış görünümü pencere ve bölge seçtiriyor; sonuçları "güncellenebilir" diye işaretliyor, çünkü `update` kipinde bir pencere
30 dk boyunca değişebilir (Bölüm 8). MongoDB okunamazsa son görüntü korunuyor ve güncel olmadığı yazılıyor.

![Şekil 9.1 — Panonun toplu görünümü: 2.988.010 temiz olay, 200 sensör, 50.021 anomali; model bazında anomali oranı. Bu ekran akış görünümü eklenmeden önce alındı. Kaynak: `kanit/iot_pano_genel.png` (Nursima)](../kanit/iot_pano_genel.png){width=15.5cm}

## Neden böyle yaptık?

**Neden MongoDB, neden özet belge?** Panonun bütün soruları "bir koşunun şu anahtarı için hazır sonuç" biçiminde. Her soru tek
bir koleksiyondan, bileşik indeksle, birkaç belge okuyarak cevaplanıyor. Sensör boyut tablosuyla birleştirme Spark'ta bir kez
yapılıyor; pano her istekte `$lookup` ya da S3 taraması yapmıyor (denormalizasyon, H8). Ölçülen en kötü p99 2,27 ms; kartın
50 ms hedefinin çok altında. Bu ölçüm küçük özet koleksiyonlarında, tek istemciyle ve sıcak önbellekle yapıldı. Çok
istemcili yükü ya da üretimdeki 480.000 olay/s girişi temsil etmiyor. Ama okunan veri miktarı olay hızıyla değil, sonuç
sayısıyla büyüyor: model, yıl, bölge ve saat sayısı sabit.

**Tutarlı yayınlama.** Pano yarım yazılmış bir koşuyu görmemeli. Kitteki MongoDB tek sunucu (replika seti yok), bu yüzden
koleksiyonlar arası işleme güvenmedik. Yeni koşuyu önce yazıp doğruluyor, en sonda tek belgelik işaretçiyi çeviriyoruz.
Aktarım yarıda kalırsa işaretçi eski, tamamlanmış koşuyu göstermeye devam ediyor.

**Parça anahtarı (shard).** Bugünkü özet koleksiyonları için parçalama gerekmiyor. Sensör düzeyinde ayrıntı koleksiyonu
büyürse aday `{sensor_id: "hashed"}`: Bölüm 6'daki ölçüme göre sıcak sensör yok (1,05) ve tek başına artan bir zaman anahtarı
bütün yazıları son parçaya yığardı. `bolge` (7 değer) ve tarih aralığı anahtarları aynı nedenle seçilmedi.

**Neden Kibana değil?** Kitteki Kibana yalnız Elasticsearch'ü okuyor. Sonuçlarımız MongoDB'de; Kibana için aynı sonuçları
ikinci bir depoya da yazmak, iki kopyayı tutarlı tutmak gerekirdi. Senaryoda serbest metin araması yok, panonun soruları
anahtarla okuma. Bu yüzden MongoDB'yi doğrudan okuyan tek bir Python süreci yetti. Uyarı panodan değil akış işinden çıkıyor;
panonun 30 s yenilemesi gösterimi en çok 30 s geciktiriyor.
