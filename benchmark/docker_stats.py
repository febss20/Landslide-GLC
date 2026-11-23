"""Pencatat pemakaian CPU dan RAM container Docker untuk sesi benchmark UAS (M1).

Dijalankan di komputer (host):
    python benchmark/docker_stats.py --sesi L1_delta_s1 --mulai
    python benchmark/docker_stats.py --sesi L1_delta_s1 --berhenti
    python benchmark/docker_stats.py --periksa results/docker_stats/L1_delta_s1_....csv

Keluaran ditulis ke results/docker_stats/{sesi}_{waktu}.csv lewat benchmark/catat.py.
"""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat
from common import config

# Empat container inti stack (D24, rencana implementasi M1).
CONTAINER_INTI = frozenset({
    "glc-uts-namenode-1",
    "glc-uts-datanode-1",
    "glc-uts-redis-1",
    "glc-uts-spark-1",
})
AWALAN_CONTAINER = os.getenv("COMPOSE_PROJECT_NAME", "glc-uts") + "-"
BATAS_SELANG_DETIK = 5.0

FAKTOR_SATUAN = {
    "B": 1,
    "KIB": 1024,
    "MIB": 1024 ** 2,
    "GIB": 1024 ** 3,
    "TIB": 1024 ** 4,
    "PIB": 1024 ** 5,
    "KB": 1000,
    "MB": 1000 ** 2,
    "GB": 1000 ** 3,
    "TB": 1000 ** 4,
    "PB": 1000 ** 5,
}
POLA_UKURAN = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)\s*$")
POLA_SESI = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


def _flags_tanpa_jendela() -> dict:
    """Hilangkan jendela konsol sementara pada Windows saat pekerja latar memanggil CLI."""
    if os.name == "nt":
        return {"creationflags": getattr(subprocess, "CREATE_NO_WINDOW", 0)}
    return {}


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def validasi_sesi(sesi: str) -> str:
    if not sesi or not POLA_SESI.match(sesi) or ".." in sesi:
        raise ValueError("Nama sesi hanya boleh huruf, angka, titik, garis bawah, atau tanda hubung")
    return sesi


def parse_byte(teks: str) -> int:
    """Ubah teks ukuran Docker seperti '1.2GiB' atau '411.8MiB' menjadi byte bulat."""
    m = POLA_UKURAN.match(teks)
    if not m:
        raise ValueError(f"Format ukuran memori tidak dikenal: {teks!r}")
    nilai = float(m.group(1))
    satuan = m.group(2).upper()
    if satuan not in FAKTOR_SATUAN:
        raise ValueError(f"Satuan memori tidak dikenal: {m.group(2)!r}")
    return int(round(nilai * FAKTOR_SATUAN[satuan]))


def parse_mem_usage(teks: str) -> tuple[int, int]:
    """Ubah teks '269.7MiB / 4GiB' menjadi pasangan (mem_byte, mem_batas_byte)."""
    bagian = teks.split("/")
    if len(bagian) != 2:
        raise ValueError(f"Format MemUsage tidak valid: {teks!r}")
    return parse_byte(bagian[0]), parse_byte(bagian[1])


def parse_cpu_persen(teks: str) -> str:
    bersih = teks.strip().rstrip("%").strip()
    return f"{float(bersih):.2f}"


def parse_baris_stats(baris_json: str, sesi: str, waktu_utc: str, awalan: str = AWALAN_CONTAINER):
    """Ubah satu baris JSON keluaran docker stats menjadi dict baris results, atau None jika di luar proyek."""
    data = json.loads(baris_json)
    nama = data.get("Name", "").strip()
    if not nama or (awalan and not nama.startswith(awalan)):
        return None
    mem_byte, mem_batas_byte = parse_mem_usage(data["MemUsage"])
    return {
        "waktu_utc": waktu_utc,
        "sesi": sesi,
        "container": nama,
        "cpu_persen": parse_cpu_persen(data["CPUPerc"]),
        "mem_byte": mem_byte,
        "mem_batas_byte": mem_batas_byte,
    }


def ambil_stats(sesi: str, awalan: str = AWALAN_CONTAINER) -> list[dict]:
    """Jalankan docker stats --no-stream sekali dan kembalikan daftar baris siap catat."""
    cmd = ["docker", "stats", "--no-stream", "--format", "{{json .}}"]
    r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", **_flags_tanpa_jendela())
    if r.returncode != 0:
        raise RuntimeError(f"docker stats gagal kode {r.returncode}: {r.stderr.strip()}")
    waktu_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    hasil = []
    for baris in r.stdout.splitlines():
        baris = baris.strip()
        if not baris:
            continue
        item = parse_baris_stats(baris, sesi, waktu_utc, awalan=awalan)
        if item is not None:
            hasil.append(item)
    return hasil


def proses_hidup(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        r = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            **_flags_tanpa_jendela(),
        )
        return str(pid) in r.stdout
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def hentikan_proses(pid: int) -> None:
    if not proses_hidup(pid):
        return
    if os.name == "nt":
        subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True, **_flags_tanpa_jendela())
    else:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass


def berkas_pid(sesi: str) -> Path:
    return ROOT / "logs" / f"docker_stats_{sesi}.pid"


def berkas_stop(sesi: str) -> Path:
    return ROOT / "logs" / f"docker_stats_{sesi}.stop"


def jalankan_pekerja(sesi: str, selang: float, keluaran_rel: str, stop_path: Path) -> int:
    while True:
        mulai = time.monotonic()
        try:
            baris_list = ambil_stats(sesi)
            for baris in baris_list:
                catat.tambah_baris(keluaran_rel, baris)
        except Exception:
            if stop_path.exists():
                break
        if stop_path.exists():
            break
        sisa = max(0.0, selang - (time.monotonic() - mulai))
        batas_tidur = time.monotonic() + sisa
        while time.monotonic() < batas_tidur:
            if stop_path.exists():
                return 0
            time.sleep(min(0.2, max(0.0, batas_tidur - time.monotonic())))
    return 0


def mulai_sesi(sesi: str, selang: float, cetak=print) -> int:
    validasi_sesi(sesi)
    if selang <= 0:
        raise ValueError("Selang harus lebih dari 0 detik")
    pid_path = berkas_pid(sesi)
    stop_path = berkas_stop(sesi)
    pid_path.parent.mkdir(parents=True, exist_ok=True)
    if pid_path.exists():
        try:
            meta = json.loads(pid_path.read_text(encoding="utf-8"))
            if proses_hidup(int(meta.get("pid", -1))):
                cetak(f"[ GAGAL ] Sesi {sesi} masih berjalan (PID {meta['pid']})")
                return 2
        except (ValueError, OSError):
            pass
        pid_path.unlink(missing_ok=True)
    stop_path.unlink(missing_ok=True)

    cap = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    keluaran_rel = f"docker_stats/{sesi}_{cap}.csv"
    keluaran_abs = config.RESULTS_DIR / keluaran_rel
    keluaran_abs.parent.mkdir(parents=True, exist_ok=True)

    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--sesi", sesi,
        "--pekerja",
        "--selang", str(selang),
        "--keluaran", keluaran_rel,
        "--berkas-stop", str(stop_path),
    ]
    kwargs = {
        "cwd": ROOT,
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
    }
    if os.name == "nt":
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP | getattr(subprocess, "CREATE_NO_WINDOW", 0)
    else:
        kwargs["start_new_session"] = True
    proc = subprocess.Popen(cmd, **kwargs)
    meta = {
        "pid": proc.pid,
        "sesi": sesi,
        "selang": selang,
        "keluaran_rel": keluaran_rel,
        "berkas_stop": str(stop_path),
        "mulai_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    pid_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")

    # Tunggu sampai sampel pertama tertulis agar sesi benar-benar aktif sebelum benchmark mulai.
    tenggat = time.monotonic() + 15.0
    while time.monotonic() < tenggat:
        if keluaran_abs.exists():
            with keluaran_abs.open(encoding="utf-8", newline="") as f:
                baris = list(csv.reader(f))
            if len(baris) > 1:
                cetak(f"[ LULUS ] Pencatat M1 mulai: sesi={sesi} pid={proc.pid} berkas=results/{keluaran_rel}")
                return 0
        if proc.poll() is not None:
            pid_path.unlink(missing_ok=True)
            cetak(f"[ GAGAL ] Pekerja M1 berhenti lebih awal dengan kode {proc.returncode}")
            return 1
        time.sleep(0.25)

    cetak(f"[ GAGAL ] Tidak ada sampel tertulis dalam 15 detik untuk sesi {sesi}")
    stop_path.write_text("stop\n", encoding="utf-8")
    time.sleep(0.5)
    hentikan_proses(proc.pid)
    pid_path.unlink(missing_ok=True)
    stop_path.unlink(missing_ok=True)
    return 1


def periksa_berkas(jalur: Path, batas_selang: float = BATAS_SELANG_DETIK) -> list[tuple[str, bool, str]]:
    """Periksa satu berkas CSV docker_stats menurut kriteria terima M1 (K1 sampai K4)."""
    p = Path(jalur)
    if not p.is_file():
        return [("K1 berkas ada", False, f"tidak ditemukan: {p}")]

    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)

    kolom_wajib = catat.KOLOM_RESULTS["docker_stats/{sesi}.csv"]
    ok_k1 = header == kolom_wajib and len(rows) > 0
    hasil = [("K1 berkas dan sampel", ok_k1, f"baris={len(rows)} header_cocok={header == kolom_wajib}")]
    if not ok_k1:
        return hasil

    per_container: dict[str, list[datetime]] = {}
    batas_set = set()
    dashboard_ada = set()
    for r in rows:
        nama = r["container"]
        ts = datetime.strptime(r["waktu_utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        per_container.setdefault(nama, []).append(ts)
        batas_set.add(int(r["mem_batas_byte"]))
        if "dashboard" in nama.lower():
            dashboard_ada.add(nama)

    selang_maks = 0.0
    for ts_list in per_container.values():
        ts_list.sort()
        for a, b in zip(ts_list, ts_list[1:]):
            selang_maks = max(selang_maks, (b - a).total_seconds())
    ok_k2 = selang_maks <= batas_selang
    hasil.append(("K2 kerapatan sampel", ok_k2, f"selang_maks={selang_maks:.3f}s batas={batas_selang:.1f}s"))

    container_ditemukan = set(per_container)
    inti_lengkap = CONTAINER_INTI.issubset(container_ditemukan)
    batas_sama = len(batas_set) == 1 and next(iter(batas_set)) > 0
    ok_k3 = inti_lengkap and batas_sama
    hasil.append((
        "K3 empat container inti dan batas memori sama",
        ok_k3,
        f"container={sorted(container_ditemukan)} mem_batas_byte={sorted(batas_set)}",
    ))

    ok_k4 = len(dashboard_ada) == 0
    hasil.append((
        "K4 dashboard mati",
        ok_k4,
        "tidak ada container dashboard" if ok_k4 else f"ditemukan={sorted(dashboard_ada)}",
    ))
    return hasil


def hentikan_sesi(sesi: str, cetak=print) -> int:
    validasi_sesi(sesi)
    pid_path = berkas_pid(sesi)
    if not pid_path.is_file():
        cetak(f"[ GAGAL ] Berkas PID tidak ditemukan untuk sesi {sesi}: {pid_path}")
        return 2

    meta = json.loads(pid_path.read_text(encoding="utf-8"))
    pid = int(meta["pid"])
    stop_path = Path(meta.get("berkas_stop", str(berkas_stop(sesi))))
    stop_path.write_text("stop\n", encoding="utf-8")

    tenggat = time.monotonic() + 10.0
    while time.monotonic() < tenggat and proses_hidup(pid):
        time.sleep(0.2)
    if proses_hidup(pid):
        hentikan_proses(pid)
        time.sleep(0.5)

    pid_path.unlink(missing_ok=True)
    stop_path.unlink(missing_ok=True)

    keluaran_abs = config.RESULTS_DIR / meta["keluaran_rel"]
    hasil = periksa_berkas(keluaran_abs)
    for nama, ok, rincian in hasil:
        cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
    lulus = all(ok for _, ok, _ in hasil)
    cetak(f"KESIMPULAN M1: {'LULUS' if lulus else 'GAGAL'}")
    return 0 if lulus else 1


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Pencatat pemakaian CPU dan RAM Docker untuk sesi benchmark UAS.")
    p.add_argument("--sesi", help="Nama sesi benchmark, misalnya L1_delta_s1")
    aksi = p.add_mutually_exclusive_group(required=True)
    aksi.add_argument("--mulai", action="store_true", help="Mulai pencatatan di latar belakang")
    aksi.add_argument("--berhenti", action="store_true", help="Hentikan pencatatan dan periksa hasilnya")
    aksi.add_argument("--periksa", type=Path, help="Periksa satu berkas CSV docker_stats")
    aksi.add_argument("--pekerja", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--selang", type=float, default=2.0, help="Selang pencatatan dalam detik (bawaan 2)")
    p.add_argument("--keluaran", help=argparse.SUPPRESS)
    p.add_argument("--berkas-stop", type=Path, help=argparse.SUPPRESS)
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    if a.pekerja:
        if not a.sesi or not a.keluaran or not a.berkas_stop:
            p.error("Mode pekerja memerlukan --sesi, --keluaran, dan --berkas-stop")
        return jalankan_pekerja(a.sesi, a.selang, a.keluaran, a.berkas_stop)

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
        if log_file:
            head_proc = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                **_flags_tanpa_jendela(),
            )
            head = head_proc.stdout.strip() if head_proc.returncode == 0 else "tidak tersedia"
            cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
            cetak("# Pelaksana Project Lead bersama asisten, peran Storage Engineer A")
            cetak("# Komit " + head)
            cetak("# Perintah python benchmark/docker_stats.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
            cetak("# SHA256 kode benchmark/docker_stats.py " + sha256_berkas(Path(__file__).resolve()))

        if a.mulai:
            if not a.sesi:
                p.error("--mulai memerlukan --sesi")
            kode = mulai_sesi(a.sesi, a.selang, cetak=cetak)
        elif a.berhenti:
            if not a.sesi:
                p.error("--berhenti memerlukan --sesi")
            kode = hentikan_sesi(a.sesi, cetak=cetak)
        elif a.periksa:
            hasil = periksa_berkas(a.periksa)
            for nama, ok, rincian in hasil:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            lulus = all(ok for _, ok, _ in hasil)
            cetak(f"KESIMPULAN M1: {'LULUS' if lulus else 'GAGAL'}")
            kode = 0 if lulus else 1
    except (OSError, ValueError, RuntimeError) as e:
        cetak(f"[ GAGAL ] {e}")
        cetak("KESIMPULAN M1: GAGAL")
        kode = 1
    finally:
        if log_file:
            cetak(f"# Kode keluar {kode}")
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
