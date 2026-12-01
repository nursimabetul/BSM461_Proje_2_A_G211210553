# 10. Veri kalitesi ve bulgular (Z10)

## Ne yaptık?

**KVKK notu.** Olayda doğrudan kişisel veri yok: ad, kimlik numarası, iletişim bilgisi, IP adresi ya da kesin konum bulunmuyor.
Alanlar bir ortam ölçümü (sıcaklık, nem, titreşim), bir sensör kimliği ve 7 değerli kaba bir bölgeden ibaret. `sensor_id` ancak
bir kişiye ya da adrese bağlanırsa dolaylı kişisel veri olur. Bu eşlemeyi sistemde tutmuyoruz. `sensor_id`'yi maskelemedik,
çünkü join, uyarı ve Kafka anahtarı olarak gerekli. İleride sensör–müşteri eşlemesi eklenirse ayrı ve erişimi kısıtlı bir
tabloda tutulmalı, analitik katmana yalnız takma ad taşınmalı.

**Kirli veri.** Toplu iş kusurlu kayıtları silmiyor, ayrı bir Delta tablosuna (karantina) ayırıyor (Tablo 10.1).

Table: Tablo 10.1 — Kirli veri: 3.000.000 kayıtlık toplu ham veride kusurlar ve karar. Kaynak: `kanit/olcumler/iot_veri_kalitesi.json`, `is/toplu_is.py`.

| Kusur | Kayıt | Oran | Ne yaptık |
|------------------------------------|----------------|----------|--------------------------------------|
| Eksik alan (alan hiç yok) | 2.983 | %0,10 | Karantina (`EKSIK_ALAN`) |
| Boş değer (`null`) | 2.947 | %0,10 | Karantina (`EKSIK_ALAN`) |
| Tekrar eden olay (6 alan aynı) | 6.073 fazla kopya | %0,20 | İlk kopya temize, diğerleri karantinaya (`TEKRAR_KAYIT`) |
| Bozuk JSON / sayıya çevrilemeyen / geçersiz zaman | 0 | %0 | Kural var, verimizde yok |
| **Karantina toplamı** | **11.990** | **%0,40** | `s3a://tablolar/iot_kirli` (Delta) |
| **Temiz** | **2.988.010** | **%99,60** | `s3a://tablolar/iot` (Delta, sürüm 0) |

![Şekil 10.1 — Toplu soru 1: sensör modeline ve kurulum yılına göre anomali oranı (sıcaklık > 35,19 ya da titreşim > 0,325). Kaynak: `kanit/grafikler/batch1_anomali_analizi.png`](../kanit/grafikler/batch1_anomali_analizi.png){width=16cm}

**Bulgu:** TX-200 en sık anomali üreten model (%2,27), SN-12 en az (%1,30). Kurulum yılıyla düzenli bir ilişki yok (2018: %1,30,
2025: %2,38, aradaki yıllar inip çıkıyor). "Eski cihaz daha sık anomali üretir" beklentisi verimizde desteklenmiyor.

![Şekil 10.2 — Toplu soru 2: bölge ve saate göre ortalama sıcaklık ve nem. Kaynak: `kanit/grafikler/batch2_saatlik_bolge_analizi.png`](../kanit/grafikler/batch2_saatlik_bolge_analizi.png){width=13cm}

**Bulgu:** Sıcaklık bütün bölgelerde aynı günlük eğriyi izliyor ve 12.00 UTC'de (15.00 TSİ) zirve yapıyor. Gece–gündüz farkı
bölgeden bağımsız: 5,06–5,09 °C. Nem saatle değişmiyor (fark ≤ 0,02). Bölgeler gün içi değişimle değil, sıcaklık düzeyiyle ayrışıyor.

## Neden böyle yaptık?

Kusurlu kaydı silmek yerine karantinaya ayırdık. Böylece ham veri değişmeden kalıyor, temiz + karantina = ham ve bir kural
yanlışsa geri dönülebiliyor. Eşik üstü ama geçerli ölçümleri kirli saymadık, çünkü toplu soru 1'in aradığı anomali tam olarak
bunlar. Tekrarların etkisini ayrıca ölçtük: sayımları %0,20 şişiriyorlar, ortalamaları pratikte değiştirmiyorlar
(`iot_tekrar_etkisi.json`). Eksik `bolge` değerleri (1.196 kayıt) `sensorler.csv`'den doldurulabilirdi. Bunu yapmadık:
karantina korunduğu için sonradan yapılabilir.

**Ek bulgu.** Numarası 17'nin katı olan 11 sensör ortalamanın %80'inden az olay gönderiyor (9.852–10.111 olay, sensör başına
ortalama 14.994). Bu bir kayıt kusuru değil, veri kaybı yaşayan sensörlere işaret ediyor (`kanit/veri_sozlugu.md`).
