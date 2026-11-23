"""Salin CSV skenario ke HDFS dan periksa byte, dijalankan dari host."""
import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path, PurePosixPath
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common import config
from common.kolom import FAKTOR_SKENARIO


def sha256(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def jalur_tujuan(skenario):
    root = PurePosixPath(config.UAS_ROOT)
    if (not root.is_absolute() or len(root.parts) < 3 or '..' in root.parts
            or '\\' in config.UAS_ROOT or ':' in config.UAS_ROOT
            or root.parts[1] != 'glc'
            or root.parts[2] in ('raw', 'delta', 'parquet')):
        raise ValueError('UAS_ROOT harus jalur absolut di bawah /glc dan terpisah dari UTS')
    return config.jalur_skenario(skenario, 'csv/data.csv')


def docker(args, check=True):
    cmd = ['docker', 'compose', 'exec', '-T',
           '-e', 'UAS_ROOT=' + config.UAS_ROOT,
           '-e', 'AGREGAT_ROOT=' + config.AGREGAT_ROOT,
           '-e', 'REDIS_DB_UAS=' + str(config.REDIS_DB_UAS), 'namenode'] + args
    r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding='utf-8')
    if check and r.returncode:
        raise RuntimeError(f'Perintah gagal kode {r.returncode}: {shlex.join(cmd)}\n{r.stderr.strip()}')
    return r


def periksa(skenario, lokal, tujuan, cetak=print):
    ada = docker(['hdfs', 'dfs', '-test', '-f', tujuan], check=False).returncode == 0
    local_sha = sha256(lokal)
    local_size = lokal.stat().st_size
    remote_sha = remote_size = None
    if ada:
        # pipefail mencegah kegagalan cat dianggap sebagai hash berkas kosong.
        command = 'hdfs dfs -cat ' + shlex.quote(tujuan) + ' | sha256sum'
        remote_sha = docker(['bash', '-o', 'pipefail', '-c', command]).stdout.split()[0]
        remote_size = int(docker(['hdfs', 'dfs', '-stat', '%b', tujuan]).stdout.strip())
    hasil = [
        ('K1 berkas ada', ada, tujuan),
        ('K2 SHA-256', ada and local_sha == remote_sha, f'lokal={local_sha} HDFS={remote_sha}'),
        ('K3 ukuran byte', ada and local_size == remote_size, f'lokal={local_size} HDFS={remote_size}'),
    ]
    for nama, ok, nilai in hasil:
        cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {skenario} {nama}: {nilai}")
    return all(ok for _, ok, _ in hasil)


def salin(skenario, lokal, tujuan, cetak=print):
    sumber = f'/input/generated/{skenario}.csv'
    # Pastikan bind mount NameNode menunjuk byte sumber yang sama dengan host.
    mount_sha = docker(['sha256sum', sumber]).stdout.split()[0]
    if mount_sha != sha256(lokal):
        raise ValueError(f'Checksum sumber NameNode berbeda dari host untuk {skenario}')
    cetak(f'# Sumber host data/generated/{skenario}.csv')
    cetak(f'# Sumber NameNode {sumber} SHA256 {mount_sha}')
    cetak(f'# Tujuan {tujuan}')
    docker(['hdfs', 'dfs', '-mkdir', '-p', tujuan.rsplit('/', 1)[0]])
    docker(['hdfs', 'dfs', '-put', '-f', sumber, tujuan])


def jalankan(skenario, cetak=print):
    pilihan = list(FAKTOR_SKENARIO) if skenario == 'semua' else [skenario]
    inputs = []
    # Periksa seluruh sumber sebelum menulis satu skenario pun.
    for n in pilihan:
        lokal = ROOT / 'data' / 'generated' / (n + '.csv')
        if not lokal.is_file() or lokal.stat().st_size == 0:
            raise ValueError(f'Sumber tidak ada atau kosong: {lokal}')
        inputs.append((n, lokal, jalur_tujuan(n)))
    lulus = True
    for n, lokal, tujuan in inputs:
        salin(n, lokal, tujuan, cetak)
        lulus = periksa(n, lokal, tujuan, cetak) and lulus
    return lulus


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--skenario', choices=[*FAKTOR_SKENARIO, 'semua'], required=True)
    p.add_argument('--log', type=Path)
    a = p.parse_args(argv)
    log = None
    if a.log:
        path = a.log if a.log.is_absolute() else ROOT / a.log
        path = path.resolve()
        if path == config.RESULTS_DIR.resolve() or config.RESULTS_DIR.resolve() in path.parents:
            p.error('Log tidak boleh ditulis ke results')
        path.parent.mkdir(parents=True, exist_ok=True)
        log = path.open('a', encoding='utf-8')
    def cetak(teks):
        print(teks, flush=True)
        if log:
            log.write(teks + '\n')
            log.flush()
    kode = 1
    try:
        head = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
        cetak('# Tanggal UTC ' + datetime.now(timezone.utc).isoformat())
        cetak('# Pelaksana Project Lead bersama asisten, peran Data Collection Engineer')
        cetak('# Komit ' + head + ', hash kode menunjukkan keadaan kerja aktual')
        cetak('# Perintah python scripts/salin_skenario_ke_hdfs.py ' + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ('UAS_ROOT', 'AGREGAT_ROOT', 'REDIS_DB_UAS'):
            cetak(f'# {key}={getattr(config, key)}')
        for name in ('scripts/salin_skenario_ke_hdfs.py', 'common/config.py', 'scripts/bersihkan.py', 'scripts/data/generate.py'):
            cetak('# SHA256 kode ' + name + ' ' + sha256(ROOT / name))
        kode = 0 if jalankan(a.skenario, cetak) else 1
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as e:
        cetak('[ GAGAL ] ' + str(e))
    finally:
        cetak('KESIMPULAN T3a: ' + ('LULUS' if kode == 0 else 'GAGAL'))
        cetak('# Kode keluar ' + str(kode))
        if log:
            log.close()
    return kode


if __name__ == '__main__':
    sys.exit(main())
