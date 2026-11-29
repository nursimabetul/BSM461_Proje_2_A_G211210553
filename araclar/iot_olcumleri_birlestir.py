"""Secili 24/29 Kasim ozet olcumlerini ortak tabloya tekrar eklemeden birlestirir.

Calistirma: docker compose exec araclar python araclar/iot_olcumleri_birlestir.py
Ham tekrar CSV'leri ve belge kopyalari bu listeye alinmaz.
"""
import csv
import hashlib
import io
import json
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path, PureWindowsPath

HEADERS = ["deney", "kapsam", "metrik", "tekrar", "deger", "birim", "kaynak", "aciklama"]
SOURCES = [
    "iot_delta_zaman_yolculugu_20261124T175718Z_36011672.csv",
    "iot_atomik_20261124T181936Z_3ca91060_delta_kontrol.csv",
    "iot_atomik_20261124T181936Z_3ca91060_parquet_kontrol.csv",
    "iot_mongo_aktarim_20261124T185013Z_a62ee8dc.csv",
    "iot_mongo_sorgu_20261124T185641Z_25024778.csv",
    "iot_akis_mongo_kontrol_20261129T194255Z_a94f245c.csv",
    "iot_pano_akis_kanit_20261129T202521Z_44bd242b.csv",
    "iot_akis_mongo_kontrol_20261129T203019Z_fbafee50.csv",
    "iot_akis_mongo_kontrol_20261129T203543Z_e660fbda.csv",
    "iot_akis_mongo_kontrol_20261129T204708Z_f703a0ab.csv",
]


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read_csv(raw, name):
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
    if reader.fieldnames != HEADERS:
        raise RuntimeError("CSV basliklari beklenenden farkli: " + name)
    rows = list(reader)
    if any(None in row or any(v is None for v in row.values()) for row in rows):
        raise RuntimeError("Eksik/fazla sutunlu CSV: " + name)
    return rows


def merge(root):
    common = root / "kanit" / "olcumler.csv"
    folder = root / "kanit" / "olcumler"
    original = common.read_bytes()
    old_rows = read_csv(original, str(common))
    seen = {tuple(row[h] for h in HEADERS) for row in old_rows}
    added = []
    audit_sources = []
    # Tum kaynaklar yazmadan once dogrulanir.
    for name in SOURCES:
        raw = (folder / name).read_bytes()
        rows = read_csv(raw, name)
        if not rows:
            raise RuntimeError("Bos ozet CSV: " + name)
        count = skipped = 0
        for row in rows:
            source = Path(row["kaynak"].replace("\\", "/"))
            if source.is_absolute() or PureWindowsPath(row["kaynak"]).drive or ".." in source.parts:
                raise RuntimeError("Beklenmeyen kaynak yolu: " + row["kaynak"])
            if len(source.parts) == 1:
                source = Path("olcumler") / source
            if not (root / "kanit" / source).is_file():
                raise RuntimeError("Kanitta gosterilen kaynak bulunamadi: " + str(source))
            row["kaynak"] = source.as_posix()
            try:
                if not Decimal(row["deger"]).is_finite():
                    raise InvalidOperation()
            except (InvalidOperation, ValueError):
                raise RuntimeError("Sayisal olmayan olcum: " + name + " / " + row["metrik"])
            if not row["deney"] or not row["metrik"]:
                raise RuntimeError("Eksik deney/metrik alani: " + name)
            identity = tuple(row[h] for h in HEADERS)
            if identity in seen:
                skipped += 1
                continue
            seen.add(identity)
            added.append(row)
            count += 1
        audit_sources.append({"dosya": "olcumler/" + name, "sha256": sha(raw),
                              "kaynak_satir": len(rows), "eklenen": count, "zaten_var": skipped})

    newline = "\r\n" if b"\r\n" in original else "\n"
    text = io.StringIO(newline="")
    csv.DictWriter(text, fieldnames=HEADERS, lineterminator=newline).writerows(added)
    separator = b"" if original.endswith((b"\r", b"\n")) else newline.encode("ascii")
    merged = original + separator + text.getvalue().encode("utf-8") if added else original
    verified = read_csv(merged, "birlestirilmis tablo")
    if not merged.startswith(original) or verified[:len(old_rows)] != old_rows or len(verified) != len(old_rows) + len(added):
        raise RuntimeError("Koruma kontrolu basarisiz; ortak tablo degistirilmedi.")
    if common.read_bytes() != original:
        raise RuntimeError("Ortak tablo baska bir islemle degisti; yeniden deneyin.")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    if added:
        temp = common.with_name("olcumler.csv." + stamp + ".tmp")
        try:
            with temp.open("xb") as handle:
                handle.write(merged)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp, common)
        finally:
            if temp.exists():
                temp.unlink()
    audit = {
        "islem": "ortak_olcum_tablosuna_ekleme", "kosu": stamp,
        "onceki_satir": len(old_rows), "eklenen_satir": len(added), "son_satir": len(verified),
        "eski_satirlar_aynen_korundu": True, "ortak_dosya_degisti": bool(added),
        "onceki_sha256": sha(original), "son_sha256": sha(merged), "kaynaklar": audit_sources,
        "betik_sha256": sha(Path(__file__).read_bytes()),
        "not": "Yeni olcum yapilmadi. Secili ozetler birlestirildi; eski satirlar ve baytlar korundu. Ayni satir yeniden eklenmez. Farkli kosular ayri gozlemlerdir.",
    }
    # Sifir eklemeli ikinci calistirmanin da ayri kaniti tutulur.
    audit_path = folder / ("iot_ortak_tablo_birlestirme_" + stamp + ".json")
    audit_path.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")
    for entry in audit_sources:
        print(entry["dosya"], "=> eklenen:", entry["eklenen"], "zaten var:", entry["zaten_var"])
    print("Onceki satir:", len(old_rows))
    print("Eklenen satir:", len(added))
    print("Toplam satir:", len(verified))
    print("Eski satirlar aynen korundu: BASARILI")
    if not added:
        print("Tum satirlar zaten var; ortak dosya baytlari degistirilmedi.")
    print("Ortak tablo:", common)
    print("Birlestirme kaydi:", audit_path)
    print("ORTAK OLCUM TABLOSU KONTROLU TAMAMLANDI")
    return audit


if __name__ == "__main__":
    merge(Path(__file__).resolve().parents[1])
