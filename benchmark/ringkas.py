"""Ringkas persentil p50 dan p95 dari berkas mentah benchmark UAS ke results/ringkasan.csv (Kartu H).

Jalankan dari akar repositori:
    python benchmark/ringkas.py --log docs/bukti/uas/H_ringkas.log
    python benchmark/ringkas.py --periksa --log docs/bukti/uas/H_ringkas_periksa.log

Persentil memakai metode peringkat terdekat sesuai rencana implementasi bagian 2.4:
nilai diurutkan naik, p-persentil adalah nilai ke ceil(p/100 * n).
Baris cache=pemanasan dan cache=startup tidak masuk persentil (bagian 4).
"""
import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
import hashlib
import math
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat
from common import config

KOLOM_RINGKASAN = catat.KOLOM_RESULTS["ringkasan.csv"]
CACHE_DIHITUNG = ("hangat", "dingin")


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def kepala_komit() -> str:
    dari_env = os.getenv("KOMIT_SUMBER", "").strip()
    if dari_env:
        return dari_env
    if shutil.which("git"):
        r = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip()
    return "tidak tersedia"


def persentil_peringkat(nilai: list[float], p: float) -> float:
    """Hitung persentil dengan metode peringkat terdekat: elemen ke ceil(p/100 * n)."""
    if not nilai:
        raise ValueError("Daftar nilai kosong")
    urut = sorted(float(x) for x in nilai)
    peringkat = math.ceil((float(p) / 100.0) * len(urut))
    idx = max(1, min(len(urut), peringkat)) - 1
    return urut[idx]


def hitung_ringkasan(results_dir: Path) -> list[dict[str, str]]:
    """Baca q1_q3.csv, q4.csv, dan q6.csv lalu susun baris ringkasan.csv secara deterministik."""
    kelompok: dict[tuple[str, str, str, str, str], list[float]] = defaultdict(list)

    p_q13 = results_dir / "q1_q3.csv"
    if p_q13.is_file():
        with p_q13.open(encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if r["cache"] in CACHE_DIHITUNG:
                    kunci = (r["skenario"], r["storage"], r["query"], "v5", r["cache"])
                    kelompok[kunci].append(float(r["ms"]))

    p_q4 = results_dir / "q4.csv"
    if p_q4.is_file():
        with p_q4.open(encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if r["cache"] in CACHE_DIHITUNG:
                    kunci = (r["skenario"], r["storage"], "Q4", r["versi"], r["cache"])
                    kelompok[kunci].append(float(r["ms"]))

    p_q6 = results_dir / "q6.csv"
    if p_q6.is_file():
        with p_q6.open(encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if r["cache"] in CACHE_DIHITUNG:
                    kunci = (r["skenario"], r["storage"], "Q6", r["versi_dibaca"], r["cache"])
                    kelompok[kunci].append(float(r["ms"]))

    baris = []
    # Urutan deterministik agar pembangkitan ulang identik byte-per-byte (C91).
    for (skenario, storage, query, versi, cache), daftar_ms in sorted(
        kelompok.items(), key=lambda x: (x[0][2], x[0][3], x[0][4], x[0][0], x[0][1])
    ):
        p50 = persentil_peringkat(daftar_ms, 50)
        p95 = persentil_peringkat(daftar_ms, 95)
        baris.append({
            "skenario": skenario,
            "storage": storage,
            "query": query,
            "versi": versi,
            "cache": cache,
            "n": str(len(daftar_ms)),
            "p50_ms": f"{p50:.3f}",
            "p95_ms": f"{p95:.3f}",
        })
    return baris


def render_csv(baris: list[dict[str, str]]) -> str:
    import io

    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=KOLOM_RINGKASAN, lineterminator="\n")
    w.writeheader()
    w.writerows(baris)
    return buf.getvalue()


def periksa_ringkasan(results_dir: Path, jalur_ringkasan: Path) -> list[tuple[str, bool, str]]:
    """Periksa C90: isi ringkasan.csv sama persis dengan hitungan ulang dari berkas mentah."""
    if not jalur_ringkasan.is_file():
        return [("C90 berkas ringkasan.csv ada", False, f"tidak ditemukan: {jalur_ringkasan}")]
    harapan_baris = hitung_ringkasan(results_dir)
    if not harapan_baris:
        return [("C90 sumber mentah tersedia", False, f"tidak ada baris mentah pada {results_dir}")]
    harapan_teks = render_csv(harapan_baris)
    aktual_teks = jalur_ringkasan.read_text(encoding="utf-8")
    sama = aktual_teks == harapan_teks
    with jalur_ringkasan.open(encoding="utf-8", newline="") as f:
        aktual_rows = list(csv.DictReader(f))
    return [
        (
            "C90 persentil ringkasan.csv sama dengan hitungan ulang",
            sama,
            f"baris_aktual={len(aktual_rows)} baris_harapan={len(harapan_baris)} identik={sama}",
        )
    ]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Hitung ringkasan p50/p95 ke results/ringkasan.csv.")
    p.add_argument("--results-dir", type=Path, default=config.RESULTS_DIR)
    p.add_argument("--keluaran", type=Path, help="Jalur berkas keluaran (bawaan <results-dir>/ringkasan.csv)")
    p.add_argument("--periksa", action="store_true", help="Periksa kecocokan ringkasan.csv tanpa menimpa")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    log_file = None
    if a.log:
        path = a.log if a.log.is_absolute() else ROOT / a.log
        path = path.resolve()
        if path == config.RESULTS_DIR.resolve() or config.RESULTS_DIR.resolve() in path.parents:
            p.error("Log tidak boleh ditulis ke results")
        path.parent.mkdir(parents=True, exist_ok=True)
        log_file = path.open("a", encoding="utf-8")

    def cetak(teks: str) -> None:
        print(teks, flush=True)
        if log_file:
            log_file.write(teks + "\n")
            log_file.flush()

    kode = 1
    try:
        results_dir = a.results_dir if a.results_dir.is_absolute() else (ROOT / a.results_dir)
        keluaran = a.keluaran if a.keluaran else (results_dir / "ringkasan.csv")
        if not keluaran.is_absolute():
            keluaran = ROOT / keluaran

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python benchmark/ringkas.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        cetak(f"# SHA256 kode benchmark/ringkas.py {sha256_berkas(ROOT / 'benchmark/ringkas.py')}")

        if a.periksa:
            hasil = periksa_ringkasan(results_dir, keluaran)
            for nama, ok, rincian in hasil:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            kode = 0 if all(ok for _, ok, _ in hasil) else 1
            return kode

        baris = hitung_ringkasan(results_dir)
        if not baris:
            cetak(f"[ GAGAL ] Tidak ada data mentah yang dapat diringkas pada {results_dir}")
            kode = 1
            return kode

        teks = render_csv(baris)
        keluaran.parent.mkdir(parents=True, exist_ok=True)
        keluaran.write_text(teks, encoding="utf-8", newline="")
        cetak(f"[ LULUS ] Menulis {len(baris)} baris ke {keluaran} (SHA256={sha256_berkas(keluaran)})")
        kode = 0
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        cetak(f"KESIMPULAN RINGKAS: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
