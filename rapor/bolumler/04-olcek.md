# 4. Ölçek ve eşik kararı (Z1)

## Ne yaptık?

Olay başına bayt sayısını iki bağımsız yoldan ölçtük. Toplu dosyada 430.702.406 bayt ÷ 3.000.000 kayıt = **143,57 bayt/olay**
(satır sonu dahil). Kafka'dan okunan 20 mesajda ortalama 142,10 bayt (satır sonu hariç). Aradaki yaklaşık 1 bayt satır sonudur.
Sıkıştırma oranını Bölüm 5'teki ölçümden aldık (Parquet-zstd = JSON × 0,0804). Hesap ve formüller:
`analiz/kisi2_veri_ve_olcek.py`, `kanit/olcumler/kisi2_olcek_hesabi.csv`.

Table: Tablo 4.1 — Zarf arkası hacim hesabı (onluk birimler: 1 GB = 10⁹ bayt). 60.000 olay/s × 143,57 bayt × 86.400 s × saklama günü.

| | 1× (kart) | 10× | 100× |
|---|---|---|---|
| Ortalama / tepe hız (olay/s) | 60 bin / 480 bin | 600 bin / 4,8 milyon | 6 milyon / 48 milyon |
| Tepe giriş, JSON | 68,9 MB/s | 689 MB/s | 6,9 GB/s |
| Günlük ham veri, JSON | 744 GB | 7,4 TB | 74 TB |
| Günlük, Parquet-zstd | 60 GB | 598 GB | 6,0 TB |
| 1.095 günlük arşiv, Parquet-zstd | 65,5 TB | 655 TB | 6,6 PB |

![Şekil 4.1 — Hacimlerin H1 §7 eşik tablosundaki yeri. Kaynak: `kanit/grafikler/kisi2_z1_esik.png`](../kanit/grafikler/kisi2_z1_esik.png){width=16cm}

## Neden böyle yaptık?

**Tek makine mi, dağıtık mı?** Bir günlük veri Parquet-zstd ile 60 GB. Bu, H1 eşik tablosunda "10–100 GB, diskten akıtarak
tek makine" bandı. Kartın istediği 3 yıllık arşiv ise 65,5 TB ve büyümeye devam ediyor: "birkaç TB'ı aşıyor ve büyüyor →
dağıtık sistem" dalı. Kararımız: **depolama dağıtık olmak zorunda; günlük toplu işleme tek güçlü makinede yapılabilir.**
Bütün arşivi tarayan bir sorgu ise tek NVMe diskten yaklaşık 3,6 saat sürer, bu da dağıtık işlemeyi gerektirir. Kitteki
3 milyon kayıt (0,43 GB) gerçek sistemin yalnız **50 saniyelik** verisi; kitteki ölçümler gerçek ölçeğin küçük bir örneğidir.

**Ortalama mı, tepe mi?** Kafka ve akış işleme **tepeye** göre planlanmalı (480.000 olay/s, 68,9 MB/s), çünkü uyarı en geç
120 s'de çıkmalı. Ortalamaya göre kurulursa tepe saatte fazla gelen olaylar kuyrukta birikir ve uyarı gecikir. Depolama ve
toplu iş ise **ortalamaya** göre planlanabilir (744 GB/gün), çünkü tepe yük günlük toplamı değiştirmez.

**İlk tıkanan bileşen.** Tek düğümlü nesne deposu. 1 TB'lık bir disk JSON ile yaklaşık 1,3 günde, Parquet ile yaklaşık 17 günde
dolar. İkinci sırada tek broker Kafka geliyor: üretimde 3 kopyayla giriş ve çoğaltma trafiği yaklaşık 207 MB/s olur, tek bir
1 Gb/s bağlantıya sığmaz.

**10× ve 100×.** 10 katta bir günlük veri bile tek sunucuyu zorlar (598 GB), toplu iş de kümeye taşınmalıdır. 100 katta
arşiv 6,6 PB'a çıkar. Bu noktada ham JSON yerine girişte doğrudan tablo biçimine yazmak ve 1.095 günlük ham saklama koşulunu
yeniden tartışmak gerekir.
