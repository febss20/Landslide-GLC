"""Uji pemulihan Redis (kill SIGKILL dan bangun-ulang dari Delta v5) untuk kartu cadangan P1 (Storage Engineer A).

Jalankan dari akar repositori di host:
    python redis/pemulihan.py --skenario s1 --jenis bangun-ulang --catat --log docs/bukti/uas/P1_pemulihan.log
    python redis/pemulihan.py --skenario s1 --jenis kill --catat --log docs/bukti/uas/P1_pemulihan.log
    python redis/pemulihan.py --periksa results/pemulihan.csv --log docs/bukti/uas/P1_periksa.log

Hanya memakai pustaka standar Python dan docker compose exec.
Menolak REDIS_DB_UAS <= 0 dan tidak pernah memanggil FLUSHALL agar database 0 (UTS) aman.
"""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat
from common import config
from common.kolom import FAKTOR_SKENARIO

CONTAINER_REDIS = "glc-uts-redis-1"


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def validasi_db_uas(db: int) -> None:
    if int(db) <= 0:
        raise ValueError(f"REDIS_DB_UAS harus lebih dari 0, terbaca {db}")


def kepala_komit() -> str:
    dari_env = os.getenv("KOMIT_SUMBER", "").strip()
    if dari_env:
        return dari_env
    if shutil.which("git"):
        r = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip()
    return "tidak tersedia"


def _jalankan(cmd: list[str], timeout: int = 300) -> tuple[int, str]:
    r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def redis_cli(db: int, *args: str) -> tuple[int, str]:
    return _jalankan(["docker", "compose", "exec", "-T", "redis", "redis-cli", "-n", str(db), *args], timeout=60)


def baca_dbsize(db: int) -> int:
    rc, out = redis_cli(db, "DBSIZE")
    if rc != 0:
        raise RuntimeError(f"Gagal membaca DBSIZE db {db}: {out.strip()}")
    m = re.search(r"(\d+)", out)
    if not m:
        raise RuntimeError(f"Format DBSIZE tidak dikenal: {out!r}")
    return int(m.group(1))


def baca_used_memory(db: int) -> int:
    rc, out = redis_cli(db, "INFO", "memory")
    if rc != 0:
        raise RuntimeError(f"Gagal membaca INFO memory: {out.strip()}")
    m = re.search(r"^used_memory:(\d+)", out, re.MULTILINE)
    if not m:
        raise RuntimeError("used_memory tidak ditemukan di INFO memory")
    return int(m.group(1))


def parse_loading(info_persistence: str) -> int:
    m = re.search(r"^loading:(\d+)", info_persistence, re.MULTILINE)
    return int(m.group(1)) if m else 1


def tunggu_redis_siap(db: int, batas_detik: float = 120.0) -> None:
    """Tunggu hingga Redis menjawab PONG dan loading:0 pada INFO persistence (bukan saat AOF/RDB masih dimuat)."""
    mulai = time.perf_counter()
    while time.perf_counter() - mulai < batas_detik:
        rc_p, out_p = redis_cli(db, "PING")
        if rc_p == 0 and "PONG" in out_p:
            rc_i, out_i = redis_cli(db, "INFO", "persistence")
            if rc_i == 0 and parse_loading(out_i) == 0:
                return
        time.sleep(0.3)
    raise TimeoutError(f"Redis tidak kunjung siap (loading:0) dalam {batas_detik} detik")


def periksa_k2_db0(db0_sebelum: int, db0_sesudah: int) -> tuple[str, bool, str]:
    ok = int(db0_sebelum) == int(db0_sesudah)
    return ("K2 database UTS (db 0) aman", ok, f"db0_sebelum={db0_sebelum} db0_sesudah={db0_sesudah}")


def periksa_pemulihan_csv(jalur: Path) -> list[tuple[str, bool, str]]:
    """Periksa kelengkapan dan konsistensi results/pemulihan.csv (K1 dan K3, C81)."""
    p = Path(jalur)
    if not p.is_file():
        return [("C81 berkas pemulihan.csv ada", False, f"tidak ditemukan: {p}")]
    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)
    if header != catat.KOLOM_RESULTS["pemulihan.csv"] or not rows:
        return [("C81 header pemulihan.csv", False, f"header_cocok={header == catat.KOLOM_RESULTS['pemulihan.csv']} baris={len(rows)}")]
    ada = {(r["skenario"], r["jenis"]) for r in rows}
    wajib = {(s, j) for s in FAKTOR_SKENARIO for j in ("kill", "bangun-ulang")}
    kurang = sorted(wajib - ada)
    salah_nilai = []
    for idx, r in enumerate(rows, 2):
        if float(r["detik"]) <= 0 or int(r["used_memory"]) <= 0:
            salah_nilai.append(idx)
        if r["jenis"] == "bangun-ulang" and int(r["kunci_sesudah"]) <= 0:
            salah_nilai.append(idx)
    return [
        ("K1 kelengkapan kill dan bangun-ulang S1..S4", len(kurang) == 0, f"baris={len(rows)} kurang={kurang}"),
        ("K3 nilai detik, used_memory, dan kunci bangun-ulang positif", len(salah_nilai) == 0, f"salah={salah_nilai}"),
    ]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Uji pemulihan Redis P1 (kill dan bangun-ulang).")
    p.add_argument("--skenario", choices=list(FAKTOR_SKENARIO))
    p.add_argument("--jenis", choices=["kill", "bangun-ulang"])
    p.add_argument("--jeda-kill", type=float, default=2.0, help="Jeda detik sebelum SIGKILL pada mode kill (bawaan 2.0)")
    p.add_argument("--catat", action="store_true", help="Tulis hasil ke results/pemulihan.csv")
    p.add_argument("--periksa", type=Path, help="Periksa berkas results/pemulihan.csv (C81)")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    if not a.periksa and not (a.skenario and a.jenis):
        p.error("Wajib memberikan --skenario dan --jenis, atau --periksa")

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
        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Storage Engineer A")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python redis/pemulihan.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")

        if a.periksa:
            hasil = periksa_pemulihan_csv(a.periksa)
            for nama, ok, rincian in hasil:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            kode = 0 if all(ok for _, ok, _ in hasil) else 1
            return kode

        try:
            validasi_db_uas(config.REDIS_DB_UAS)
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 2
            return kode

        db = int(config.REDIS_DB_UAS)
        tunggu_redis_siap(db)
        db0_sebelum = baca_dbsize(0)
        kunci_sebelum = baca_dbsize(db)
        cetak(f"# Awal skenario={a.skenario} jenis={a.jenis} db0={db0_sebelum} db{db}={kunci_sebelum}")

        hasil = []
        if a.jenis == "bangun-ulang":
            rc_fl, out_fl = redis_cli(db, "FLUSHDB")
            if rc_fl != 0:
                raise RuntimeError(f"FLUSHDB db {db} gagal: {out_fl.strip()}")
            cetak(f"# FLUSHDB khusus db {db}: {out_fl.strip()}")

            mulai = time.perf_counter()
            cmd_muat = [
                "docker", "compose", "exec", "-T",
                "-e", f"UAS_ROOT={config.UAS_ROOT}",
                "-e", f"AGREGAT_ROOT={config.AGREGAT_ROOT}",
                "-e", f"REDIS_DB_UAS={db}",
                "-e", f"KOMIT_SUMBER={kepala_komit()}",
                "spark", "python", "redis/muat_uas.py",
                "--skenario", a.skenario, "--versi", "5", "--jadikan-aktif",
            ]
            rc_m, out_m = _jalankan(cmd_muat, timeout=600)
            detik = time.perf_counter() - mulai
            if rc_m != 0:
                raise RuntimeError(f"muat_uas.py gagal (kode {rc_m}): {out_m[-600:]}")

            kunci_sesudah = baca_dbsize(db)
            used_mem = baca_used_memory(db)
            db0_sesudah = baca_dbsize(0)
            m_db = re.search(rf"Akhir db{db}_DBSIZE=(\d+)", out_m)
            # muat_uas mencetak Akhir DBSIZE tepat sebelum SET glc:current.
            target_kunci = int(m_db.group(1)) + 1 if m_db else -1
            rc_cur, out_cur = redis_cli(db, "GET", config.KUNCI_VERSI)
            cur_ok = rc_cur == 0 and out_cur.strip() == "5"
            hasil.append(periksa_k2_db0(db0_sebelum, db0_sesudah))
            hasil.append((
                "K3 kunci bangun-ulang cocok hasil muat_uas.py",
                kunci_sesudah == target_kunci and cur_ok,
                f"kunci_sesudah={kunci_sesudah} target={target_kunci} glc:current={out_cur.strip()!r}",
            ))
        else:
            if kunci_sebelum == 0:
                raise RuntimeError(f"Database {db} kosong sebelum uji kill; muat {a.skenario} v5 lebih dulu")
            if a.jeda_kill > 0:
                time.sleep(a.jeda_kill)
            rc_k, out_k = _jalankan(["docker", "kill", "--signal", "SIGKILL", CONTAINER_REDIS], timeout=60)
            if rc_k != 0:
                raise RuntimeError(f"docker kill gagal: {out_k.strip()}")
            cetak(f"# SIGKILL dikirim ke {CONTAINER_REDIS}")

            mulai = time.perf_counter()
            rc_up, out_up = _jalankan(["docker", "compose", "up", "-d", "redis"], timeout=120)
            if rc_up != 0:
                raise RuntimeError(f"docker compose up -d redis gagal: {out_up.strip()}")
            tunggu_redis_siap(db)
            detik = time.perf_counter() - mulai

            kunci_sesudah = baca_dbsize(db)
            used_mem = baca_used_memory(db)
            db0_sesudah = baca_dbsize(0)
            hasil.append(periksa_k2_db0(db0_sebelum, db0_sesudah))
            hasil.append((
                "K3 Redis pulih dan loading:0 sesudah SIGKILL",
                detik > 0 and used_mem > 0,
                f"kunci_sebelum={kunci_sebelum} kunci_sesudah={kunci_sesudah} hilang={kunci_sebelum - kunci_sesudah} detik={detik:.3f} used_memory={used_mem}",
            ))

        cetak(
            f"# Hasil {a.skenario} {a.jenis}: kunci_sebelum={kunci_sebelum} kunci_sesudah={kunci_sesudah} "
            f"detik={detik:.3f} used_memory={used_mem}"
        )
        lulus = all(ok for _, ok, _ in hasil)
        for nama, ok, rincian in hasil:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {a.jenis} {nama}: {rincian}")

        if a.catat and lulus:
            catat.tambah_baris("pemulihan.csv", {
                "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "skenario": a.skenario,
                "jenis": a.jenis,
                "kunci_sebelum": kunci_sebelum,
                "kunci_sesudah": kunci_sesudah,
                "detik": detik,
                "used_memory": used_mem,
            })
            cetak("# Tercatat 1 baris di results/pemulihan.csv")

        kode = 0 if lulus else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        cetak(f"KESIMPULAN P1: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
