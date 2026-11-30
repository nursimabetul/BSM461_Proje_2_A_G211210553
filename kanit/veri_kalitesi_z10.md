# Veri kalitesi ve bulgular (Adım 13 · Z10) — derleme

Grup **G211210553** · Şablon 3 (IoT). Derleyen: Kişi 2 (Abdurrahman Doğan). Raporun 10. bölümü buradan yazılacak.
Bu dosya yeni ölçüm yapmaz; gruptaki ölçümleri tek yerde toplar. Her sayının kaynağı yanında yazılı.

## 1. KVKK notu

Ayrıntı: `kanit/veri_sozlugu.md` §3. Özet: olayda doğrudan kişisel veri yok (ad, kimlik, iletişim, IP, kesin konum yok).
`sensor_id` ancak bir kişiye/adrese bağlanırsa dolaylı kişisel veri olur. Bu eşleme sistemde tutulmuyor. `sensor_id`
maskelenmiyor, çünkü join, uyarı ve Kafka anahtarı olarak gerekli. 7 değerli `bolge` kişiyi ayırt edemeyecek kadar kaba.
İleride sensör–müşteri eşlemesi eklenirse ayrı, erişimi kısıtlı tabloda tutulur ve analitik katmana yalnız takma ad taşınır.

## 2. Kirli veri — tek tablo

Kaynak: 3.000.000 kayıtlık toplu ham veri (`s3://ham/iot/`, 14 gün).

| Kusur | Kaç kayıt | Oran | Ne yaptık | Kaynak |
|---|---|---|---|---|
| Eksik alan (alan hiç yok, ör. `bolge`) | 2.983 | %0,10 | Karantinaya (`EKSIK_ALAN`) | `iot_veri_kalitesi.json` (Kişi 1) |
| Boş değer (`null`) | 2.947 | %0,10 | Karantinaya (`EKSIK_ALAN` kuralı null/boş metni de yakalar) | aynı |
| En az bir eksik/null/boş alan (yukarıdakilerin birleşimi, örtüşmeli) | 5.930 | %0,20 | — | aynı |
| Tekrar eden olay (6 alanın tamamı aynı) | 6.073 fazladan kopya | %0,20 | İlk kopya temize, diğerleri karantinaya (`TEKRAR_KAYIT`, `row_number` ile) | aynı · `is/toplu_is.py` |
| Bozuk JSON / sayıya çevrilemeyen değer / geçersiz zaman | 0 | %0 | Kural var, verimizde rastlanmadı | `iot_veri_kalitesi.json` |
| **Karantina toplamı** | **11.990** | **%0,40** | Ayrı Delta tablosu `s3a://tablolar/iot_kirli` (silinmedi, incelenebilir) | 3.000.000 − 2.988.010 (temiz tablo, `iot_mongo_toplu_*.json`) |
| **Temiz** | **2.988.010** | %99,60 | `s3a://tablolar/iot` (Delta sürüm 0) | `iot_delta_zaman_yolculugu_*.json` |

Karar gerekçesi: kusurlu kayıt **silinmiyor, karantinaya ayrılıyor**. Ham veri değişmeden kalıyor; temiz + karantina = ham.
Anormal ama geçerli sensör değerleri (ör. eşik üstü sıcaklık) kirli sayılmıyor, çünkü onlar toplu soru 1'in aradığı anomali.
Tekrarların etkisi ölçüldü: sayımlar %0,20 şişiyor, ortalamalar pratikte değişmiyor (`iot_tekrar_etkisi.json`, Kişi 1).
Eksik `bolge` (1.196 kayıt) `sensorler.csv`'den doldurulabilirdi. Bunu yapmadık: karantina ve ham veri korunduğu için
sonradan eklenebilir.

> ⚠️ Karantinanın nedenlere göre dağılımı (`KARANTİNA NEDENLERİ` çıktısı, `is/toplu_is.py`) depoda kayıtlı değil.
> 11.990 bir farktır (hesap). Kişi 3'ten bu çıktının ham hâli istendi.

## 3. İki grafik ve bulgular (toplu sorular, Kişi 3)

**Şekil A — `kanit/grafikler/batch1_anomali_analizi.png`** (toplu soru 1: model ve kurulum yılına göre anomali oranı;
anomali = sıcaklık > 35,19 ya da titreşim > 0,325).
Bulgu: **TX-200 modeli en sık anomali üreten model (%2,27); en az SN-12 (%1,30). Kurulum yılıyla düzenli bir ilişki yok
(2018: %1,30, 2025: %2,38, aradaki yıllar inip çıkıyor). "Eski cihaz daha sık arıza üretir" hipotezi verimizde desteklenmiyor.**
Kaynak: `kanit/grafikler/batch1_model.csv`, `batch1_yil.csv`.

**Şekil B — `kanit/grafikler/batch2_saatlik_bolge_analizi.png`** (toplu soru 2: bölge × saat sıcaklık ve nem).
Bulgu: **Sıcaklık bütün bölgelerde aynı günlük eğriyi izliyor, 12.00 UTC'de (15.00 TSİ) zirve yapıyor. Gece–gündüz farkı
bölgeden bağımsız: 5,06–5,09 °C. Nem saatle değişmiyor (fark ≤ 0,02).** Yani bölgeler sıcaklık düzeyiyle ayrışıyor,
gün içi değişimle değil. "Gece-gündüz farkı en yüksek bölge" sorusunun cevabı (Doğu Anadolu, 5,09 °C) ölçüm hassasiyeti
düzeyinde bir farktır.
Kaynak: `kanit/grafikler/batch2_gece_gunduz.csv`, `batch2_saatlik.csv`.

> ⚠️ Tutarlılık: `batch1_model.csv`'deki toplam kayıt 2.987.941; temiz Delta tablosu 2.988.010 (MongoDB'ye aktarılan sonuçlar
> bununla hesaplandı, ör. KM-5 896.426 ↔ csv'de 896.401). Grafikler toplu işin daha önceki bir koşusundan. Oranlar aynı
> (ör. KM-5 %1,91), ama raporda tek kaynak kullanılmalı. Kişi 3'ten grafiklerin son temiz tablodan yeniden üretilmesi istendi.

## 4. Ek bulgular (Kişi 2)

- **Veri kaybı yaşayan sensörler:** Numarası 17'nin katı olan 11 sensör ortalamanın %80'inden az olay gönderiyor
  (9.852–10.111 olay, ortalama 14.994). Kaynak: `kanit/veri_sozlugu.md` §2, `kisi2_kusur_ornekleri.json`.
- **Akış tarafı (isteğe bağlı ek grafik):** `kanit/grafikler/kisi2_k1_kafka_kesinti.png`. Kafka kesintisinde akış sorusu 2'nin
  ölçtüğü ortalama gecikme ~5 s'den 35,7 s'ye çıkıyor (K1d). Z11 ile ortak.
