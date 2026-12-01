# 6. Bölümleme, çoğaltma ve tutarlılık (Z3)

## Ne yaptık?

Aynı 3.000.000 kaydı üç aday anahtarla Spark'ın hash bölümlemesine (`pmod(hash(anahtar), 8)`) soktuk ve her bölümdeki kayıt
sayısını saydık (Tablo 6.1). Ölçüt "en dolu bölüm ÷ ortalama bölüm": 1'e yakınsa yük dengeli, büyüdükçe bir görev ötekileri
bekletiyor. Ayrıca tarih anahtarını ve tekrar kayıtların sonuca etkisini ölçtük.

Table: Tablo 6.1 — Bölüm anahtarı adayları (8 bölüm, 3.000.000 kayıt). Kaynak: `kanit/olcumler/iot_dagilim_kontrol.json`, `iot_dagilim_ozet.csv`, `iot_tarih_dagilimi.json`.

| Anahtar | Farklı değer | En dolu bölüm | En dolu ÷ ortalama | Boş bölüm | Not |
|--------------------|---------------|----------------|---------------------|------------|------------------------------------|
| `sensor_id` | 201 | 502.486 | 1,34 | 0 | En büyük sensör payı %0,52 |
| `bolge` | 8 | 1.288.601 | 3,44 | 3 | 7 bölge + boş değer; 3 bölüm boş |
| `bolge` + `sensor_id` | 407 | 462.183 | 1,23 | 0 | En dengeli |
| olay tarihi (UTC) | 14 | — | 2,29 | 1 | Her gün ~214.285 kayıt |

"Farklı değer" sayısına boş (`null`) anahtar da dahil; `sensor_id`'si boş 1.175, `bolge`'si boş 1.196 kayıt var.
En kalabalık sensör (`sensor-091`, 15.724 kayıt) sensör başına ortalamanın yalnız 1,05 katı: veride sıcak anahtar yok.
Tarihlerin kendisi eşit dağılmış (13 gün 214.285, son gün 214.295 kayıt); dengesizlik 14 değerin 8 bölüme hash'le
dağıtılmasından geliyor.

Tekrar kayıtlar: ham verinin 6.073 satırı tam tekrar (%0,20). Tekrarlar silinince kayıt sayısı ve sıcaklık toplamı %0,20
düşüyor, ortalama sıcaklık ise yalnız %0,0008 değişiyor (21,34402 → 21,34384 °C; `iot_tekrar_etkisi.json`). Yani sayım
ve toplam sorguları tekrara duyarlı, ortalama pratikte değil.

## Neden böyle yaptık?

**Anahtar: `sensor_id`.** `bolge` yalnız 7 değer aldığı için 8 bölümün 3'ünü boş bırakıyor ve en dolu bölüm ortalamanın 3,4
katı. Bu, iş süresinin en yavaş görevle belirlendiği çarpık bölüm durumudur (H3, H5). Bileşik anahtar biraz daha dengeli
(1,23), ama sorgularımız bölge + sensör çiftini birlikte aramıyor; tek başına `sensor_id` hem Kafka anahtarı (Bölüm 8) hem
servis katmanı parça anahtarı adayı (Bölüm 9) olarak her katmanda aynı kalıyor. Tarih ise bölümleme değil dizin anahtarı
olarak kullanılıyor (`tarih=`, Bölüm 5): budama için iyi, yük dağıtmak için az değerli.

**Çoğaltma.** Kitte her şey tek kopya: Kafka tek broker, konu RF=1; SeaweedFS tek veri sunucusu. Docker volume kalıcılık
sağlar ama yedek kopya değildir. Üretim için hedefimiz Kafka'da en az 3 broker, RF=3, `min.insync.replicas=2` ve
`acks=all`; nesne deposunda farklı hata alanlarında 3 kopya (`kanit/veri_kararlari.md`).

**Tutarlılık (CAP/PACELC).** Kafka yolu için tercihimiz CP/EC: senkron kopya koşulu sağlanmazsa yazı başarılı sayılmaz
(bölünmede tutarlılık), normal durumda kopya onayının getirdiği gecikmeyi kabul ediyoruz (H3). Bir sensör okumasını
kaybetmek, birkaç milisaniye geç yazmaktan pahalı. Bu iddia tek bir ağ bölünmesi testiyle sınanmadı; kitte çok düğüm yok.
