"""Revisi Parquet R1 sampai R5 lewat tulis ulang partisi via jalur antara (kartu T4c, Performance Analyst).

Contoh perintah di container spark:
    docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran r1,r2 --catat --log docs/bukti/uas/T4c_s1_r1_r2.log
    docker compose exec -T spark python parquet/salin_versi.py --skenario s1 --catat --log docs/bukti/uas/Q6_salin_s1.log
    docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran r3,r4,r5 --catat --log docs/bukti/uas/T4c_s1.log
"""
import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import shlex
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat, ukuran
from common import config
from common.kolom import FAKTOR_SKENARIO, JUMLAH_RECORD_DIHARAPKAN, KOLOM_BERSIH
from parquet import salin_versi
from scripts.data import revisi as t4a

NOMOR_PUTARAN = {"r1": 1, "r2": 2, "r3": 3, "r4": 4, "r5": 5}


def urai_putaran(teks: str) -> list[str]:
    if teks == "semua":
        return list(t4a.URUTAN_PUTARAN)
    bagian = [b.strip() for b in teks.split(",") if b.strip()]
    if not bagian:
        raise ValueError("Putaran tidak boleh kosong")
    for b in bagian:
        if b not in NOMOR_PUTARAN:
            raise ValueError(f"Putaran tidak dikenal: {b}")
    nomor = [NOMOR_PUTARAN[b] for b in bagian]
    if nomor != sorted(set(nomor)):
        raise ValueError(f"Daftar putaran harus unik dan berurutan naik: {teks}")
    return bagian


def validasi_opsi(varian: str, tabel: str) -> None:
    if varian == "terkumpul" and tabel == "utama":
        raise ValueError("Varian terkumpul dilarang dijalankan pada --tabel utama; gunakan --tabel q5_terkumpul")


def validasi_jalur_log(jalur_log: Path | None) -> None:
    if jalur_log is None:
        return
    tujuan = jalur_log.resolve()
    try:
        tujuan.relative_to(config.RESULTS_DIR.resolve())
    except ValueError:
        return
    raise ValueError(f"Log bukti tidak boleh ditulis ke results/: {jalur_log}")


def jalur_koreksi_putaran(skenario: str, putaran: str, varian: str, prefix_koreksi: str | None = None) -> str:
    if prefix_koreksi:
        return config.jalur_skenario(skenario, f"{prefix_koreksi.strip('/')}/{putaran}")
    if varian == "terkumpul" and putaran in t4a.PUTARAN_TERKUMPUL:
        return config.jalur_skenario(skenario, f"koreksi_terkumpul/{putaran}")
    return config.jalur_skenario(skenario, f"koreksi/{putaran}")


def boleh_catat_q5(putaran: str, varian: str) -> bool:
    if varian == "tersebar":
        return True
    return putaran in t4a.PUTARAN_TERKUMPUL


def jalur_tabel_delta(skenario: str, tabel: str, jalur_khusus: str | None = None) -> str:
    if jalur_khusus:
        return config.jalur_skenario(skenario, jalur_khusus.strip("/"))
    if tabel == "utama":
        return config.jalur_skenario(skenario, "delta")
    if tabel == "q5_terkumpul":
        return config.jalur_skenario(skenario, "q5_terkumpul/delta")
    raise ValueError(f"Tabel tidak dikenal: {tabel}")


def jalur_tabel_parquet(skenario: str, tabel: str, jalur_khusus: str | None = None) -> str:
    if jalur_khusus:
        return config.jalur_skenario(skenario, jalur_khusus.strip("/"))
    if tabel == "utama":
        return config.jalur_skenario(skenario, "parquet")
    if tabel == "q5_terkumpul":
        return config.jalur_skenario(skenario, "q5_terkumpul/parquet")
    raise ValueError(f"Tabel tidak dikenal: {tabel}")


def jalur_antara_root(skenario: str, tabel: str, jalur_khusus: str | None = None) -> str:
    if jalur_khusus:
        return config.jalur_skenario(skenario, f"{jalur_khusus.strip('/')}_antara")
    if tabel == "utama":
        return config.jalur_skenario(skenario, "parquet_antara")
    if tabel == "q5_terkumpul":
        return config.jalur_skenario(skenario, "q5_terkumpul/parquet_antara")
    raise ValueError(f"Tabel tidak dikenal: {tabel}")


def hitung_file_partisi(spark, jalur_root: str, tahun_list: list[int]) -> int:
    """Hitung jumlah berkas data Parquet pada partisi tahun yang ditentukan."""
    from common.spark import _sistem_berkas

    fs, _ = _sistem_berkas(spark, jalur_root)
    HPath = spark._jvm.org.apache.hadoop.fs.Path
    total = 0
    for y in tahun_list:
        p = HPath(f"{jalur_root.rstrip('/')}/tahun={y}")
        if not fs.exists(p):
            continue
        for st in fs.listStatus(p):
            nama = st.getPath().getName()
            if not st.isDirectory() and nama.endswith(".parquet"):
                total += 1
    return total


def potret_mtime_partisi_lain(spark, jalur_tabel: str, tahun_kena: list[int]) -> dict[str, int]:
    """Catat waktu ubah (mtime) semua berkas di partisi tahun yang tidak terkena revisi."""
    from common.spark import _sistem_berkas

    kena_set = {f"tahun={int(y)}" for y in tahun_kena}
    fs, p_root = _sistem_berkas(spark, jalur_tabel)
    peta: dict[str, int] = {}
    for st_dir in fs.listStatus(p_root):
        nama_dir = st_dir.getPath().getName()
        if not st_dir.isDirectory() or not nama_dir.startswith("tahun=") or nama_dir in kena_set:
            continue
        for st_f in fs.listStatus(st_dir.getPath()):
            if not st_f.isDirectory():
                peta[f"{nama_dir}/{st_f.getPath().getName()}"] = int(st_f.getModificationTime())
    return peta


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def kepala_komit() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True, stderr=subprocess.DEVNULL
        ).strip()
    except Exception:
        return "tidak tersedia di container"


def jalankan_satu_putaran(
    spark,
    skenario: str,
    jalur_parquet: str,
    jalur_antara_induk: str,
    putaran: str,
    varian: str,
    tabel: str,
    prefix_koreksi: str | None = None,
    catat_hasil: bool = False,
    lewati_cek_baris_antara: bool = False,
) -> dict:
    from pyspark.sql import functions as F
    from common.spark import _sistem_berkas, jalur_ada

    no_putaran = NOMOR_PUTARAN[putaran]
    putaran_kini = salin_versi.baca_status_putaran_hdfs(spark, jalur_parquet)
    if putaran_kini != no_putaran - 1:
        raise PermissionError(
            f"Penolakan urutan putaran {putaran}: status _putaran saat ini r{putaran_kini}, "
            f"harus r{no_putaran - 1} (mencegah putaran dobel atau lompat)"
        )

    uri_kor = jalur_koreksi_putaran(skenario, putaran, varian, prefix_koreksi=prefix_koreksi)
    if not jalur_ada(spark, uri_kor):
        raise FileNotFoundError(f"Tabel koreksi tidak ditemukan: {uri_kor}")

    koreksi = spark.read.parquet(uri_kor)
    kol_harapan = t4a.kolom_koreksi(putaran)
    if list(koreksi.columns) != kol_harapan:
        raise ValueError(f"Skema koreksi {putaran} tidak sesuai: {list(koreksi.columns)} != {kol_harapan}")

    baris_koreksi = int(koreksi.count())
    tahun_kena = sorted(int(r["tahun"]) for r in koreksi.select("tahun").distinct().collect())
    if not tahun_kena:
        raise ValueError(f"Daftar tahun koreksi kosong untuk {putaran}")

    file_dihapus = hitung_file_partisi(spark, jalur_parquet, tahun_kena)
    file_tahun_2010 = hitung_file_partisi(spark, jalur_parquet, [t4a.TAHUN_TERKUMPUL])
    mtime_sebelum = potret_mtime_partisi_lain(spark, jalur_parquet, tahun_kena)

    jalur_antara = f"{jalur_antara_induk.rstrip('/')}/{putaran}"
    fs, _ = _sistem_berkas(spark, jalur_parquet)
    HPath = spark._jvm.org.apache.hadoop.fs.Path
    kol_ubah = [c for c in koreksi.columns if c not in ("event_id", "tahun")]

    # Ukur waktu dari langkah 2 sampai langkah 5 selesai (kontrak T4c).
    mulai = time.perf_counter()

    # Langkah 2: baca hanya partisi yang terkena.
    df_lama = spark.read.parquet(jalur_parquet).filter(F.col("tahun").isin(tahun_kena))
    n_lama = int(df_lama.count())

    # Langkah 3: left join dan ganti hanya kolom koreksi dengan coalesce.
    k_tanpa_tahun = koreksi.drop("tahun")
    gabung = df_lama.alias("t").join(k_tanpa_tahun.alias("k"), on="event_id", how="left")
    ekspresi = []
    for c in KOLOM_BERSIH:
        if c in kol_ubah:
            ekspresi.append(F.coalesce(F.col(f"k.{c}"), F.col(f"t.{c}")).alias(c))
        else:
            ekspresi.append(F.col(f"t.{c}").alias(c))
    df_baru = gabung.select(*ekspresi)

    # Langkah 4: tulis ke jalur antara dan pastikan selesai serta jumlah baris cocok.
    df_baru.write.mode("overwrite").partitionBy("tahun").parquet(jalur_antara)
    n_antara = int(spark.read.parquet(jalur_antara).count())
    if not lewati_cek_baris_antara and n_antara != n_lama:
        raise RuntimeError(
            f"Jumlah baris jalur antara tidak cocok sebelum tukar partisi: "
            f"antara={n_antara} lama={n_lama}. Partisi lama tidak diubah."
        )
    file_ditambah = hitung_file_partisi(spark, jalur_antara, tahun_kena)

    # Langkah 5: tukar setiap partisi yang terkena lalu hapus jalur antara.
    for y in tahun_kena:
        lama = HPath(f"{jalur_parquet.rstrip('/')}/tahun={y}")
        baru = HPath(f"{jalur_antara.rstrip('/')}/tahun={y}")
        if not fs.exists(baru):
            raise RuntimeError(f"Partisi hasil antara tidak ditemukan untuk tahun={y}: {baru}")
        fs.delete(lama, True)
        if not fs.rename(baru, lama):
            raise RuntimeError(f"rename gagal untuk tahun={y}")
    fs.delete(HPath(jalur_antara_induk), True)

    detik = time.perf_counter() - mulai

    # Langkah 6: tulis status _putaran dan periksa partisi lain tidak tersentuh.
    salin_versi.tulis_teks_hdfs(
        spark,
        f"{jalur_parquet.rstrip('/')}/{salin_versi.NAMA_STATUS_PUTARAN}",
        f"{no_putaran}\n",
    )
    mtime_sesudah = potret_mtime_partisi_lain(spark, jalur_parquet, tahun_kena)
    partisi_lain_utuh = mtime_sebelum == mtime_sesudah
    antara_bersih = not fs.exists(HPath(jalur_antara_induk))

    row_ukuran = None
    if catat_hasil:
        if boleh_catat_q5(putaran, varian):
            catat.tambah_baris(
                "q5.csv",
                {
                    "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "skenario": skenario,
                    "storage": "parquet",
                    "putaran": putaran,
                    "varian": varian,
                    "baris_koreksi": baris_koreksi,
                    "baris_diperbarui": n_lama,
                    "file_ditambah": file_ditambah,
                    "file_dihapus": file_dihapus,
                    "detik": detik,
                },
            )
        if tabel == "utama":
            row_ukuran = ukuran.ukur_hdfs(spark, skenario, "parquet", putaran, jalur_tabel=jalur_parquet)
            catat.tambah_baris("ukuran.csv", row_ukuran)

    return {
        "putaran": putaran,
        "tahun_terkena": tahun_kena,
        "baris_koreksi": baris_koreksi,
        "baris_partisi_ditulis_ulang": n_lama,
        "file_ditambah": file_ditambah,
        "file_dihapus": file_dihapus,
        "file_tahun_2010": file_tahun_2010,
        "detik": detik,
        "partisi_lain_utuh": partisi_lain_utuh,
        "jumlah_partisi_lain": len({k.split("/")[0] for k in mtime_sebelum}),
        "antara_bersih": antara_bersih,
        "ukuran": row_ukuran,
    }


def verifikasi_v5_parquet(
    spark,
    skenario: str,
    jalur_parquet: str,
    jalur_delta_pembanding: str,
) -> list[tuple[str, bool, str]]:
    """Verifikasi T4c K1 (setara Delta v5 lewat exceptAll dua arah) dan K2 (jumlah baris 11.033 x f)."""
    from common.spark import jalur_ada

    hasil: list[tuple[str, bool, str]] = []
    df_p = spark.read.parquet(jalur_parquet).select(*KOLOM_BERSIH)
    n_p = int(df_p.count())
    target_n = JUMLAH_RECORD_DIHARAPKAN * FAKTOR_SKENARIO[skenario]
    hasil.append((
        "K2 jumlah baris Parquet sesudah R5 tetap 11.033 x f",
        n_p == target_n,
        f"baris={n_p} target={target_n}",
    ))

    if not jalur_ada(spark, jalur_delta_pembanding):
        hasil.append(("K1 setara Delta v5", False, f"Delta pembanding tidak ditemukan: {jalur_delta_pembanding}"))
        return hasil

    df_d = spark.read.format("delta").load(jalur_delta_pembanding).select(*KOLOM_BERSIH)
    sel_pd = int(df_p.exceptAll(df_d).count())
    sel_dp = int(df_d.exceptAll(df_p).count())
    hasil.append((
        "K1 exceptAll dua arah antara Parquet sesudah R5 dan Delta v5",
        sel_pd == 0 and sel_dp == 0,
        f"parquet_minus_delta={sel_pd} delta_minus_parquet={sel_dp}",
    ))
    return hasil


def buat_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Terapkan revisi R1 sampai R5 pada Parquet lewat tulis ulang partisi (T4c).")
    p.add_argument("--skenario", required=True, choices=("s1", "s2", "s3", "s4"))
    p.add_argument("--putaran", default="semua", help="r1..r5, semua, atau daftar koma terurut (mis. r1,r2)")
    p.add_argument("--varian", choices=("tersebar", "terkumpul"), default="tersebar")
    p.add_argument("--tabel", choices=("utama", "q5_terkumpul"), default="utama")
    p.add_argument("--jalur-tabel", default=None, help="Override jalur relatif tabel Parquet (khusus uji gagal)")
    p.add_argument("--jalur-delta", default=None, help="Override jalur relatif Delta pembanding (khusus uji gagal)")
    p.add_argument("--prefix-koreksi", default=None, help="Override prefix folder koreksi (khusus uji gagal)")
    p.add_argument("--lewati-cek-baris-antara", action="store_true", help="Khusus uji gagal T4c")
    p.add_argument("--catat", action="store_true", help="Tulis results/q5.csv dan (untuk utama) results/ukuran.csv")
    p.add_argument("--log", type=Path, default=None, help="Jalur berkas log bukti (di luar results/)")
    return p


def main(argv: list[str] | None = None) -> int:
    a = buat_parser().parse_args(argv)
    try:
        validasi_jalur_log(a.log)
        t4a.validasi_akar(config.UAS_ROOT)
        validasi_opsi(a.varian, a.tabel)
        putaran_list = urai_putaran(a.putaran)
    except ValueError as e:
        print(f"[ GAGAL ] {e}", file=sys.stderr)
        return 2

    log_file = None
    if a.log:
        a.log.parent.mkdir(parents=True, exist_ok=True)
        log_file = a.log.open("w", encoding="utf-8", newline="\n")

    def cetak(baris: str) -> None:
        print(baris)
        if log_file:
            log_file.write(baris + "\n")

    kode = 1
    spark = None
    try:
        jalur_pq = jalur_tabel_parquet(a.skenario, a.tabel, a.jalur_tabel)
        jalur_ant = jalur_antara_root(a.skenario, a.tabel, a.jalur_tabel)
        jalur_delta = jalur_tabel_delta(a.skenario, a.tabel, a.jalur_delta)

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python parquet/revisi.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("parquet/revisi.py", "parquet/salin_versi.py", "common/config.py", "common/kolom.py", "common/spark.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")
        cetak(f"# Target {jalur_pq} varian={a.varian} tabel={a.tabel} putaran={','.join(putaran_list)} catat={a.catat}")

        from common.spark import buat_spark, jalur_ada

        spark = buat_spark(f"T4c-parquet-revisi-{a.skenario}-{a.varian}", delta=True)
        if not jalur_ada(spark, jalur_pq):
            cetak(f"[ GAGAL ] Tabel Parquet tidak ditemukan: {jalur_pq}")
            kode = 2
            return kode

        semua_cek: list[tuple[str, bool, str]] = []
        for putaran in putaran_list:
            try:
                info = jalankan_satu_putaran(
                    spark,
                    a.skenario,
                    jalur_pq,
                    jalur_ant,
                    putaran,
                    a.varian,
                    a.tabel,
                    prefix_koreksi=a.prefix_koreksi,
                    catat_hasil=a.catat,
                    lewati_cek_baris_antara=a.lewati_cek_baris_antara,
                )
            except (PermissionError, FileNotFoundError) as e:
                cetak(f"[ GAGAL ] {e}")
                kode = 2
                return kode

            uk_teks = ""
            if info["ukuran"]:
                uk = info["ukuran"]
                uk_teks = (
                    f" u1_byte_total={uk['byte_total']} u1_files={uk['jumlah_file']} u1_rasio={uk['rasio_csv']}"
                )
            cetak(
                f"# {a.skenario} parquet {putaran} ({a.varian}): tahun_kena={len(info['tahun_terkena'])} "
                f"baris_koreksi={info['baris_koreksi']} baris_partisi_ulang={info['baris_partisi_ditulis_ulang']} "
                f"file+={info['file_ditambah']} file-={info['file_dihapus']} detik={info['detik']:.3f}{uk_teks}"
            )

            target_kor = t4a.target_baris_putaran(a.skenario, putaran)
            semua_cek.append((
                f"Q5-K2 {putaran} baris koreksi sama dengan T4a",
                info["baris_koreksi"] == target_kor,
                f"koreksi={info['baris_koreksi']} target={target_kor}",
            ))
            semua_cek.append((
                f"Q5-K3 {putaran} file ditambah dan dihapus positif",
                info["file_ditambah"] > 0 and info["file_dihapus"] > 0,
                f"file_ditambah={info['file_ditambah']} file_dihapus={info['file_dihapus']}",
            ))
            semua_cek.append((
                f"K3 {putaran} partisi lain tidak disentuh",
                info["partisi_lain_utuh"],
                f"partisi_lain={info['jumlah_partisi_lain']} mtime_tetap={info['partisi_lain_utuh']}",
            ))
            semua_cek.append((
                f"K4 {putaran} jalur antara bersih",
                info["antara_bersih"],
                f"antara_bersih={info['antara_bersih']}",
            ))
            if a.varian == "terkumpul" and putaran in t4a.PUTARAN_TERKUMPUL:
                ok_q5_k4 = (
                    info["tahun_terkena"] == [t4a.TAHUN_TERKUMPUL]
                    and info["file_dihapus"] == info["file_tahun_2010"]
                )
                semua_cek.append((
                    f"Q5-K4 {putaran} terkumpul hanya satu partisi tahun=2010",
                    ok_q5_k4,
                    f"tahun_terkena={info['tahun_terkena']} file_dihapus={info['file_dihapus']} "
                    f"file_tahun_2010={info['file_tahun_2010']}",
                ))

        if salin_versi.baca_status_putaran_hdfs(spark, jalur_pq) == 5:
            semua_cek.extend(verifikasi_v5_parquet(spark, a.skenario, jalur_pq, jalur_delta))

        for nama, ok, rincian in semua_cek:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {nama}: {rincian}")

        kode = 0 if all(ok for _, ok, _ in semua_cek) else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN T4c: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
