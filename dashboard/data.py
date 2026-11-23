"""Lapisan baca Redis untuk dashboard UAS (T7, Storage Engineer A).

Modul ini hanya membaca Redis (tidak ada perintah tulis).
Bawaan database adalah 1 (atau sesuai REDIS_DB / REDIS_DB_UAS) dan menolak database 0.
"""
import os
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.config import KUNCI_VERSI

POLA_KUBUS = re.compile(r"^glc:v(\d+):kubus$")


def konfigurasi_redis() -> tuple[str, int, int]:
    """Ambil (host, port, db) efektif untuk dashboard. Bawaan db=1, menolak db <= 0."""
    host = os.getenv("REDIS_HOST", "redis")
    port = int(os.getenv("REDIS_PORT", "6379"))
    db_teks = os.getenv("REDIS_DB")
    if db_teks is None or db_teks == "":
        db_teks = os.getenv("REDIS_DB_UAS", "1")
    db = int(db_teks)
    if db <= 0:
        raise ValueError(f"Dashboard harus memakai database Redis > 0, terbaca {db}")
    return host, port, db


def koneksi():
    """Buat klien Redis hanya baca ke database UAS."""
    import redis

    host, port, db = konfigurasi_redis()
    return redis.Redis(host=host, port=port, db=db, decode_responses=True)


def daftar_versi(r=None) -> list[int]:
    """Daftar nomor versi yang tersedia berdasarkan keberadaan kunci glc:v{n}:kubus."""
    klien = r if r is not None else koneksi()
    ditemukan = set()
    for kunci in klien.scan_iter(match="glc:v*:kubus", count=100):
        m = POLA_KUBUS.match(str(kunci))
        if m:
            ditemukan.add(int(m.group(1)))
    return sorted(ditemukan)


def versi_aktif(r=None) -> int | None:
    """Baca nomor versi aktif dari glc:current, fallback ke versi tersedia terakhir bila tidak ada."""
    klien = r if r is not None else koneksi()
    tersedia = daftar_versi(klien)
    nilai = klien.get(KUNCI_VERSI)
    if nilai is not None and str(nilai).isdigit():
        v = int(nilai)
        if not tersedia or v in tersedia:
            return v
    return tersedia[-1] if tersedia else None


def kubus(versi: int, r=None):
    """Baca glc:v{versi}:kubus menjadi DataFrame terstruktur dengan metadata versi."""
    import pandas as pd

    klien = r if r is not None else koneksi()
    mentah = klien.hgetall(f"glc:v{int(versi)}:kubus")
    kolom = ["tahun", "bulan", "kode", "kategori", "pemicu", "jumlah", "korban", "berkorban", "terisi"]
    baris = []
    for field, val in mentah.items():
        bag_k = field.split("|")
        bag_v = val.split("|")
        if len(bag_k) != 5 or len(bag_v) != 4:
            continue
        baris.append({
            "tahun": int(bag_k[0]),
            "bulan": int(bag_k[1]),
            "kode": bag_k[2],
            "kategori": bag_k[3],
            "pemicu": bag_k[4],
            "jumlah": int(bag_v[0]),
            "korban": int(bag_v[1]),
            "berkorban": int(bag_v[2]),
            "terisi": int(bag_v[3]),
        })
    df = pd.DataFrame(baris, columns=kolom)
    df.attrs["versi"] = int(versi)
    return df


def negara(versi: int, kode: str, r=None) -> dict:
    """Baca ringkasan satu negara dari glc:v{versi}:country:{kode}."""
    klien = r if r is not None else koneksi()
    mentah = klien.hgetall(f"glc:v{int(versi)}:country:{kode}")
    if not mentah:
        return {}
    pemicu = {}
    for k, v in mentah.items():
        if k.startswith("pemicu:"):
            pemicu[k.split(":", 1)[1]] = int(v)
    return {
        "kode": kode,
        "jumlah": int(mentah.get("jumlah", 0)),
        "korban": int(mentah.get("korban", 0)),
        "pemicu": pemicu,
        "versi": int(versi),
    }


def semua_negara(versi: int, r=None):
    """Baca semua kunci glc:v{versi}:country:* menjadi DataFrame ringkasan negara."""
    import pandas as pd

    klien = r if r is not None else koneksi()
    awalan = f"glc:v{int(versi)}:country:"
    kunci_list = sorted(klien.scan_iter(match=f"{awalan}*", count=500))
    kolom = ["kode", "jumlah", "korban"]
    if not kunci_list:
        df = pd.DataFrame([], columns=kolom)
        df.attrs["versi"] = int(versi)
        return df
    pipa = klien.pipeline(transaction=False)
    for k in kunci_list:
        pipa.hgetall(k)
    hasil_list = pipa.execute()
    baris = []
    for k, isi in zip(kunci_list, hasil_list):
        if not isi:
            continue
        kode = k[len(awalan):]
        baris.append({
            "kode": kode,
            "jumlah": int(isi.get("jumlah", 0)),
            "korban": int(isi.get("korban", 0)),
        })
    df = pd.DataFrame(baris, columns=kolom)
    if not df.empty:
        df = df.sort_values(by=["jumlah", "kode"], ascending=[False, True]).reset_index(drop=True)
    df.attrs["versi"] = int(versi)
    return df


def kejadian(versi: int, event_id, r=None) -> dict | None:
    """Baca satu HASH kejadian dari glc:v{versi}:ev:{event_id}."""
    klien = r if r is not None else koneksi()
    isi = klien.hgetall(f"glc:v{int(versi)}:ev:{event_id}")
    if not isi:
        return None
    hasil = dict(isi)
    hasil["event_id"] = int(event_id) if str(event_id).isdigit() else str(event_id)
    hasil["versi"] = int(versi)
    return hasil


def _ambil_daftar_ev(klien, versi: int, pasangan: list) -> list[dict]:
    if not pasangan:
        return []
    pipa = klien.pipeline(transaction=False)
    for eid, _ in pasangan:
        pipa.hgetall(f"glc:v{int(versi)}:ev:{eid}")
    isi_list = pipa.execute()
    hasil = []
    for (eid, skor), isi in zip(pasangan, isi_list):
        item = dict(isi) if isi else {}
        item["event_id"] = int(eid) if str(eid).isdigit() else str(eid)
        item["skor"] = skor
        item["versi"] = int(versi)
        hasil.append(item)
    return hasil


def terbaru(versi: int, kode: str, n: int = 20, r=None) -> list[dict]:
    """Baca n kejadian terakhir pada satu kode negara dari glc:v{versi}:recent:{kode}."""
    klien = r if r is not None else koneksi()
    pasangan = klien.zrevrange(f"glc:v{int(versi)}:recent:{kode}", 0, max(0, int(n) - 1), withscores=True)
    return _ambil_daftar_ev(klien, versi, pasangan)


def top(versi: int, kode: str | None = None, n: int = 10, r=None) -> list[dict]:
    """Baca n kejadian paling mematikan secara global atau per kode negara."""
    klien = r if r is not None else koneksi()
    kunci = f"glc:v{int(versi)}:top:fatal" if not kode else f"glc:v{int(versi)}:top:fatal:{kode}"
    pasangan = klien.zrevrange(kunci, 0, max(0, int(n) - 1), withscores=True)
    return _ambil_daftar_ev(klien, versi, pasangan)


def sumber(versi: int, r=None):
    """Baca glc:v{versi}:sumber:tahun menjadi DataFrame kolom [tahun, sumber]."""
    import pandas as pd

    klien = r if r is not None else koneksi()
    mentah = klien.hgetall(f"glc:v{int(versi)}:sumber:tahun")
    baris = [{"tahun": int(k), "sumber": int(v)} for k, v in mentah.items()]
    df = pd.DataFrame(baris, columns=["tahun", "sumber"])
    if not df.empty:
        df = df.sort_values(by="tahun").reset_index(drop=True)
    df.attrs["versi"] = int(versi)
    return df


def akurasi(versi: int, r=None):
    """Baca glc:v{versi}:akurasi menjadi DataFrame kolom [kode, akurasi, jumlah]."""
    import pandas as pd

    klien = r if r is not None else koneksi()
    mentah = klien.hgetall(f"glc:v{int(versi)}:akurasi")
    baris = []
    for field, val in mentah.items():
        bag = field.split("|", 1)
        if len(bag) != 2:
            continue
        baris.append({"kode": bag[0], "akurasi": bag[1], "jumlah": int(val)})
    df = pd.DataFrame(baris, columns=["kode", "akurasi", "jumlah"])
    if not df.empty:
        df = df.sort_values(by=["kode", "akurasi"]).reset_index(drop=True)
    df.attrs["versi"] = int(versi)
    return df


def selisih(r=None) -> dict:
    """Baca ringkasan perbandingan versi v0 dan v5 dari glc:selisih:v0:v5."""
    klien = r if r is not None else koneksi()
    mentah = klien.hgetall("glc:selisih:v0:v5")
    return {k: int(v) if str(v).lstrip("-").isdigit() else v for k, v in mentah.items()}
