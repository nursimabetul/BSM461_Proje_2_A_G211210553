::: {custom-style="Subtitle"}
BSM 461 Büyük Veriye Giriş · 2026–2027 Güz · Dr. Öğr. Üyesi Sümeyye Kaynak
:::

::: {custom-style="Title"}
IoT sensör telemetrisi için uçtan uca büyük veri hattı
:::

::: {custom-style="Subtitle"}
Dönem projesi raporu · Şablon 3: IoT sensör telemetrisi ve anomali
:::

| Grup kodu | G211210553 |
|-------------------------|--------------------------------------------------------------------------------|
| Şube | 2 |
| Üyeler | Nursima Betül Ballı (G211210553) · Abdurrahman Doğan (B181210394) · Zeynep Sude Öncü (`[öğrenci no]`) |
| Depo | <https://github.com/nursimabetul/BSM461_Proje_2_A_G211210553> |
| Teslim commit kimliği | `[teslim etiketinin commit kimliği — Adım 17'de yazılacak]` |
| Teslim tarihi | 11 Aralık 2026 |

Table: Senaryo kartı (`kanit/senaryo.txt`, `senaryo.py --grup G211210553 --sablon iot`)

| Koşul | Değer |
|-------------------------|---------------------------------------------------------------------------|
| Sistem | bir sensör ağı (200 sensör, 7 bölge) |
| Ortalama hız | saniyede 60.000 ölçüm |
| Tepe yük | en yoğun saatte ortalamanın 8 katı |
| Uyarı süresi | akış sorusunun cevabı en geç 120 saniyede çıkmalı |
| Geç veri | olayların %15'i en fazla 30 dakika geç gelir |
| Kayıp sınırı | sayıma girmeyen (geç kalıp atılan) olaylar en fazla %1 |
| Saklama | ham veri 1.095 gün saklanır |
| Servis sorgusu | p99 en fazla 50 ms |

```{=openxml}
<w:p><w:r><w:br w:type="page"/></w:r></w:p>
```
