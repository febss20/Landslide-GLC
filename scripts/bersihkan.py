import argparse
import csv
import datetime
import io
import os
import re
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import common.config as config_mod
import common.kolom as kolom_mod

_DEFAULT_CLEAN_COLUMNS = [
    "event_id",
    "event_date",
    "tahun",
    "bulan",
    "event_title",
    "event_description",
    "landslide_category",
    "landslide_trigger",
    "landslide_size",
    "landslide_setting",
    "fatality_count",
    "injury_count",
    "country_name",
    "country_code",
    "admin_division_name",
    "location_accuracy",
    "latitude",
    "longitude",
    "storm_name",
    "source_name",
    "event_import_source",
    "is_synthetic",
    "source_event_id",
]

KOLOM_BERSIH = getattr(kolom_mod, "KOLOM_BERSIH", _DEFAULT_CLEAN_COLUMNS)
DEFAULT_OUTPUT = ROOT_DIR / "data" / "generated" / "s1.csv"
DEFAULT_RAW_REFERENCE = ROOT_DIR / "data" / "raw" / getattr(config_mod, "NAMA_CSV", "Global_Landslide_Catalog_Export_rows.csv")
DEFAULT_DATE_PATTERN = "MM/dd/yyyy hh:mm:ss a"
TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")

TEXT_CLEAN_COLUMNS = (
    "event_title",
    "event_description",
    "landslide_category",
    "landslide_trigger",
    "landslide_size",
    "landslide_setting",
    "country_name",
    "country_code",
    "admin_division_name",
    "location_accuracy",
    "storm_name",
    "source_name",
    "event_import_source",
)

# Sumber: docs/rencana-implementasi-uas.md Lampiran B & docs/angka-acuan.md
EXPECTED_RECORD_COUNT = 11033
EXPECTED_EVENT_684_DATE = "2008-08-01 00:00:00"
EXPECTED_FATALITY_FILLED = 9648
EXPECTED_FATALITY_TOTAL = 31061
EXPECTED_INJURY_FILLED = 5359
MULTILINE_EVENT_IDS = {"955", "4713", "7148", "10276", "10568", "10799", "10979"}

EXPECTED_YEAR_COUNTS = {
    1988: 1,
    1993: 1,
    1995: 1,
    1996: 2,
    1997: 10,
    1998: 12,
    2003: 2,
    2004: 1,
    2005: 2,
    2006: 13,
    2007: 412,
    2008: 553,
    2009: 423,
    2010: 1536,
    2011: 1324,
    2012: 794,
    2013: 1132,
    2014: 1035,
    2015: 1341,
    2016: 1183,
    2017: 1255,
}

EXPECTED_MONTH_COUNTS = {
    1: 968,
    2: 805,
    3: 987,
    4: 843,
    5: 796,
    6: 988,
    7: 1294,
    8: 1149,
    9: 887,
    10: 736,
    11: 643,
    12: 937,
}

EXPECTED_EMPTY_COUNTS = {
    "event_id": 0,
    "event_date": 0,
    "tahun": 0,
    "bulan": 0,
    "event_title": 0,
    "event_description": 862,
    "landslide_category": 1,
    "landslide_trigger": 23,
    "landslide_size": 9,
    "landslide_setting": 69,
    "fatality_count": 1385,
    "injury_count": 5674,
    "country_name": 1562,
    "country_code": 1562,
    "admin_division_name": 1637,
    "location_accuracy": 2,
    "latitude": 0,
    "longitude": 0,
    "storm_name": 10456,
    "source_name": 0,
    "event_import_source": 1563,
    "is_synthetic": 0,
    "source_event_id": 0,
}


def resolve_repo_path(raw_path: Path) -> Path:
    return raw_path if raw_path.is_absolute() else ROOT_DIR / raw_path


def is_inside_results(path: Path) -> bool:
    results_dir = getattr(config_mod, "RESULTS_DIR", ROOT_DIR / "results")
    results_root = Path(results_dir).resolve()
    resolved_target = path.resolve()
    return resolved_target == results_root or results_root in resolved_target.parents


def _read_git_head_fallback() -> tuple[str, str]:
    git_dir = ROOT_DIR / ".git"
    head_file = git_dir / "HEAD"
    if not head_file.is_file():
        return "tidak_diketahui", "tidak_diketahui"
    head_text = head_file.read_text(encoding="utf-8").strip()
    if not head_text.startswith("ref: "):
        return "HEAD", head_text[:7]
    ref_rel = head_text[5:].strip()
    branch = ref_rel.removeprefix("refs/heads/")
    ref_file = git_dir / ref_rel
    if ref_file.is_file():
        return branch, ref_file.read_text(encoding="utf-8").strip()[:7]
    packed_refs = git_dir / "packed-refs"
    if packed_refs.is_file():
        for line in packed_refs.read_text(encoding="utf-8").splitlines():
            if not line.startswith("#") and " " in line:
                sha, ref_name = line.split(" ", 1)
                if ref_name.strip() == ref_rel:
                    return branch, sha[:7]
    return branch, "tidak_diketahui"


def _git_metadata() -> tuple[str, str]:
    try:
        branch_proc = subprocess.run(
            ["git", "-C", str(ROOT_DIR), "rev-parse", "--abbrev-ref", "HEAD"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        commit_proc = subprocess.run(
            ["git", "-C", str(ROOT_DIR), "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if branch_proc.returncode == 0 and commit_proc.returncode == 0:
            return branch_proc.stdout.strip(), commit_proc.stdout.strip()
    except OSError:
        pass
    return _read_git_head_fallback()


def write_evidence_log(log_path: Path, command_text: str, output_text: str) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    timestamp_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    branch, commit = _git_metadata()
    header_lines = [
        f"# Kartu T1 (Cleaning S1), {timestamp_utc}",
        "# Peran: Data Collection Engineer (M Gus Sairi - 23051204126)",
        f"# Branch/Komit: {branch} @ {commit}",
        f"# Perintah: {command_text}",
        "",
    ]
    log_path.write_text("\n".join(header_lines) + output_text, encoding="utf-8", newline="\n")


def _load_raw_reference(raw_csv_path: Path) -> dict[str, dict[str, str]]:
    with raw_csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return {row["event_id"]: row for row in reader}


def verify_clean_s1(clean_csv_path: Path, raw_csv_path: Path) -> list[tuple[str, bool, str]]:
    if not clean_csv_path.is_file():
        return [("Berkas S1 bersih tersedia", False, f"tidak ditemukan: {clean_csv_path}")]
    if not raw_csv_path.is_file():
        return [("CSV mentah acuan tersedia", False, f"tidak ditemukan: {raw_csv_path}")]

    raw_bytes = clean_csv_path.read_bytes()
    has_cr = b"\r" in raw_bytes
    has_bom = raw_bytes.startswith(b"\xef\xbb\xbf")

    with clean_csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, None) or []
        clean_rows = []
        empty_physical_rows = 0
        wrong_width_rows = 0
        for row in reader:
            if not row:
                empty_physical_rows += 1
                continue
            if len(row) != len(header):
                wrong_width_rows += 1
                continue
            clean_rows.append(row)

    results: list[tuple[str, bool, str]] = []
    row_count_ok = (
        len(clean_rows) == EXPECTED_RECORD_COUNT
        and empty_physical_rows == 0
        and wrong_width_rows == 0
        and not has_cr
        and not has_bom
    )
    results.append((
        f"Jumlah baris {EXPECTED_RECORD_COUNT:,} dan format LF UTF-8",
        row_count_ok,
        f"baris={len(clean_rows)}, kosong={empty_physical_rows}, salah_kolom={wrong_width_rows}, cr={has_cr}, bom={has_bom}",
    ))

    header_ok = header == list(KOLOM_BERSIH)
    results.append((
        "Header sama dengan KOLOM_BERSIH (23 kolom)",
        header_ok,
        f"ditemukan {len(header)} kolom" if header_ok else f"header={header[:5]}... ({len(header)} kolom)",
    ))

    raw_by_id = _load_raw_reference(raw_csv_path)
    col_idx = {name: idx for idx, name in enumerate(header)}
    if "event_id" not in col_idx:
        results.append(("Himpunan event_id sama dengan CSV mentah", False, "kolom event_id tidak ada"))
        return results

    eid_pos = col_idx["event_id"]
    clean_ids = [row[eid_pos] for row in clean_rows]
    clean_id_set = set(clean_ids)
    raw_id_set = set(raw_by_id.keys())
    ids_ok = len(clean_ids) == len(clean_id_set) and clean_id_set == raw_id_set
    results.append((
        "Himpunan event_id identik dan unik",
        ids_ok,
        f"unik={len(clean_id_set)}, duplikat={len(clean_ids) - len(clean_id_set)}, selisih={len(clean_id_set ^ raw_id_set)}",
    ))

    if "event_date" in col_idx:
        date_pos = col_idx["event_date"]
        valid_dates = sum(1 for row in clean_rows if TIMESTAMP_RE.match(row[date_pos]))
        date_684 = next((row[date_pos] for row in clean_rows if row[eid_pos] == "684"), None)
        date_ok = valid_dates == EXPECTED_RECORD_COUNT and date_684 == EXPECTED_EVENT_684_DATE
        results.append((
            "Format event_date yyyy-MM-dd HH:mm:ss UTC dan sampel event_id 684",
            date_ok,
            f"valid={valid_dates}/{len(clean_rows)}, id_684={date_684}",
        ))
    else:
        results.append(("Format event_date yyyy-MM-dd HH:mm:ss UTC dan sampel event_id 684", False, "kolom event_date tidak ada"))

    if "tahun" in col_idx:
        year_pos = col_idx["tahun"]
        year_counts: Counter[int] = Counter()
        invalid_years = 0
        for row in clean_rows:
            try:
                year_counts[int(row[year_pos])] += 1
            except ValueError:
                invalid_years += 1
        years_ok = invalid_years == 0 and dict(year_counts) == EXPECTED_YEAR_COUNTS
        results.append((
            "Sebaran 21 tahun sesuai Lampiran B",
            years_ok,
            f"tahun_unik={len(year_counts)}, tahun_2010={year_counts.get(2010, 0)}, invalid={invalid_years}",
        ))
    else:
        results.append(("Sebaran 21 tahun sesuai Lampiran B", False, "kolom tahun tidak ada"))

    if "bulan" in col_idx:
        month_pos = col_idx["bulan"]
        month_counts: Counter[int] = Counter()
        invalid_months = 0
        for row in clean_rows:
            try:
                month_counts[int(row[month_pos])] += 1
            except ValueError:
                invalid_months += 1
        months_ok = invalid_months == 0 and dict(month_counts) == EXPECTED_MONTH_COUNTS
        results.append((
            "Sebaran 12 bulan sesuai Lampiran B",
            months_ok,
            f"bulan_unik={len(month_counts)}, juli={month_counts.get(7, 0)}, invalid={invalid_months}",
        ))
    else:
        results.append(("Sebaran 12 bulan sesuai Lampiran B", False, "kolom bulan tidak ada"))

    if header_ok:
        empty_counts = {
            col_name: sum(1 for row in clean_rows if row[col_idx[col_name]] == "")
            for col_name in KOLOM_BERSIH
        }
        empty_mismatches = {
            col_name: (empty_counts[col_name], EXPECTED_EMPTY_COUNTS[col_name])
            for col_name in KOLOM_BERSIH
            if empty_counts[col_name] != EXPECTED_EMPTY_COUNTS[col_name]
        }
        empty_ok = len(clean_rows) == EXPECTED_RECORD_COUNT and not empty_mismatches
        results.append((
            "Jumlah nilai kosong per kolom sesuai kontrak (23 kolom)",
            empty_ok,
            "semua cocok" if empty_ok else f"beda={empty_mismatches}",
        ))
    else:
        results.append(("Jumlah nilai kosong per kolom sesuai kontrak (23 kolom)", False, "header tidak lengkap"))

    if "fatality_count" in col_idx and "injury_count" in col_idx:
        fat_pos = col_idx["fatality_count"]
        inj_pos = col_idx["injury_count"]
        fat_values = []
        fat_invalid = 0
        inj_filled = 0
        inj_invalid = 0
        for row in clean_rows:
            if row[fat_pos] != "":
                try:
                    fat_values.append(int(row[fat_pos]))
                except ValueError:
                    fat_invalid += 1
            if row[inj_pos] != "":
                try:
                    int(row[inj_pos])
                    inj_filled += 1
                except ValueError:
                    inj_invalid += 1
        counts_ok = (
            fat_invalid == 0
            and inj_invalid == 0
            and len(fat_values) == EXPECTED_FATALITY_FILLED
            and sum(fat_values) == EXPECTED_FATALITY_TOTAL
            and inj_filled == EXPECTED_INJURY_FILLED
        )
        results.append((
            "Statistik fatality_count dan injury_count",
            counts_ok,
            f"korban_terisi={len(fat_values)}, total_korban={sum(fat_values)}, cedera_terisi={inj_filled}",
        ))
    else:
        results.append(("Statistik fatality_count dan injury_count", False, "kolom korban/cedera tidak ada"))

    if "is_synthetic" in col_idx and "source_event_id" in col_idx:
        syn_pos = col_idx["is_synthetic"]
        src_pos = col_idx["source_event_id"]
        false_count = sum(1 for row in clean_rows if row[syn_pos] == "false")
        src_match_count = sum(1 for row in clean_rows if row[src_pos] == row[eid_pos])
        syn_ok = false_count == EXPECTED_RECORD_COUNT and src_match_count == EXPECTED_RECORD_COUNT
        results.append((
            "Kolom sintetis is_synthetic=false dan source_event_id=event_id",
            syn_ok,
            f"false={false_count}, source_match={src_match_count}",
        ))
    else:
        results.append(("Kolom sintetis is_synthetic=false dan source_event_id=event_id", False, "kolom sintetis tidak ada"))

    if all(col in col_idx for col in TEXT_CLEAN_COLUMNS):
        text_mismatches = 0
        multiline_ok_ids: set[str] = set()
        desc_pos = col_idx["event_description"]
        for row in clean_rows:
            eid = row[eid_pos]
            raw_row = raw_by_id.get(eid)
            if raw_row is None:
                text_mismatches += 1
                continue
            row_diff = False
            for col_name in TEXT_CLEAN_COLUMNS:
                if row[col_idx[col_name]] != raw_row[col_name]:
                    row_diff = True
                    break
            if row_diff:
                text_mismatches += 1
            elif eid in MULTILINE_EVENT_IDS and "\n" in row[desc_pos]:
                multiline_ok_ids.add(eid)
        text_ok = ids_ok and text_mismatches == 0 and multiline_ok_ids == MULTILINE_EVENT_IDS
        results.append((
            "Isi 13 kolom teks dan 7 record multiline utuh (C11)",
            text_ok,
            f"selisih_teks={text_mismatches}, multiline_utuh={len(multiline_ok_ids)}/7",
        ))
    else:
        results.append(("Isi 13 kolom teks dan 7 record multiline utuh (C11)", False, "kolom teks tidak lengkap"))

    return results


def run_spark_clean(
    source_uri: str,
    output_path: Path,
    date_pattern: str,
) -> tuple[bool, list[tuple[str, bool, str]], str | None]:
    from common.baca_csv import SKEMA_BERSIH, baca_csv_bersih, baca_csv_mentah, bersihkan, tulis_csv_bersih
    from common.spark import buat_spark, jalur_ada

    spark = buat_spark("bersihkan_s1", delta=False)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    temp_dir = output_path.parent / f"_tmp_s1_{os.getpid()}"
    try:
        if "://" not in source_uri and Path(source_uri).exists():
            source_uri = Path(source_uri).resolve().as_uri()

        if not jalur_ada(spark, source_uri):
            return False, [], f"CSV mentah tidak ditemukan: {source_uri}"

        df_raw = baca_csv_mentah(spark, source_uri)
        df_clean = bersihkan(df_raw, pola_tanggal=date_pattern)

        output_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.rmtree(temp_dir, ignore_errors=True)
        tulis_csv_bersih(df_clean, temp_dir.resolve().as_uri())

        part_files = sorted(temp_dir.glob("part-*.csv"))
        if len(part_files) != 1:
            return False, [], f"Diharapkan 1 berkas part-*.csv, ditemukan {len(part_files)}"

        shutil.move(str(part_files[0]), str(output_path))
        shutil.rmtree(temp_dir, ignore_errors=True)

        df_readback = baca_csv_bersih(spark, output_path.resolve().as_uri())
        actual_schema = [(f.name, f.dataType.simpleString()) for f in df_readback.schema.fields]
        expected_schema = [(f.name, f.dataType.simpleString()) for f in SKEMA_BERSIH.fields]
        readback_count = df_readback.count()
        readback_ok = actual_schema == expected_schema and readback_count == EXPECTED_RECORD_COUNT
        spark_checks = [(
            "Baca balik Spark lewat baca_csv_bersih (skema 23 kolom UTC)",
            readback_ok,
            f"baris={readback_count}, skema_sesuai={actual_schema == expected_schema}",
        )]
        return True, spark_checks, None
    except Exception as exc:
        return False, [], str(exc)
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)
        spark.stop()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Cleaning dataset GLC S1 menjadi 23 kolom bersih.")
    parser.add_argument("--keluaran", type=Path, default=DEFAULT_OUTPUT, help="Jalur keluaran CSV bersih S1.")
    parser.add_argument("--sumber", default=None, help="URI/jalur CSV mentah sumber (bawaan RAW_CSV HDFS).")
    parser.add_argument("--acuan-mentah", type=Path, default=DEFAULT_RAW_REFERENCE, help="Jalur CSV mentah lokal untuk verifikasi.")
    parser.add_argument("--pola-tanggal", default=DEFAULT_DATE_PATTERN, help="Pola parse timestamp event_date.")
    parser.add_argument("--hanya-periksa", action="store_true", help="Hanya jalankan pemeriksaan C10/C11 pada CSV keluaran.")
    parser.add_argument("--muat-ulang", action="store_true", help="Timpa berkas keluaran bila sudah ada.")
    parser.add_argument("--log", type=Path, default=None, help="Salin hasil pemeriksaan ke log bukti (tidak boleh di results/).")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    output_path = resolve_repo_path(args.keluaran)
    raw_ref_path = resolve_repo_path(args.acuan_mentah)
    log_path = resolve_repo_path(args.log) if args.log is not None else None

    if log_path is not None and is_inside_results(log_path):
        print("Kesalahan: --log tidak boleh ditulis ke folder results/.", file=sys.stderr)
        return 2

    if not args.hanya_periksa and output_path.exists() and not args.muat_ulang:
        print(f"Berkas sudah ada di {output_path}. Jalankan dengan --muat-ulang untuk menimpa.", file=sys.stderr)
        return 2

    buffer = io.StringIO()

    def emit(line: str) -> None:
        print(line)
        buffer.write(line + "\n")

    command_str = " ".join(["python", "scripts/bersihkan.py", *(argv if argv is not None else sys.argv[1:])])

    spark_checks: list[tuple[str, bool, str]] = []
    if not args.hanya_periksa:
        default_raw_uri = getattr(
            config_mod,
            "RAW_CSV",
            "hdfs://namenode:8020/glc/raw/Global_Landslide_Catalog_Export_rows.csv",
        )
        source_uri = args.sumber or default_raw_uri
        emit(f"Sumber CSV mentah : {source_uri}")
        emit(f"Keluaran S1 bersih: {output_path}")
        ok, spark_checks, error_msg = run_spark_clean(source_uri, output_path, args.pola_tanggal)
        if not ok:
            emit(f"[ GAGAL ] Proses cleaning Spark ({error_msg})")
            emit("KESIMPULAN bersihkan S1: GAGAL")
            if log_path is not None:
                write_evidence_log(log_path, command_str, buffer.getvalue())
            return 1

    checks = spark_checks + verify_clean_s1(output_path, raw_ref_path)
    for name, passed, detail in checks:
        tag = "LULUS" if passed else "GAGAL"
        emit(f"[ {tag} ] {name} ({detail})")

    all_passed = all(passed for _, passed, _ in checks)
    emit(f"KESIMPULAN bersihkan S1: {'LULUS' if all_passed else 'GAGAL'}")

    if log_path is not None:
        write_evidence_log(log_path, command_str, buffer.getvalue())

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
