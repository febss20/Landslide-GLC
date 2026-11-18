import argparse
import csv
import datetime
import hashlib
import io
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import common.config as config_mod
import common.kolom as kolom_mod

# Sumber: docs/rencana-implementasi-uas.md Bagian 2.2, Kartu T2 & Lampiran B
_DEFAULT_SCENARIO_FACTORS = {"s1": 1, "s2": 10, "s3": 50, "s4": 100}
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
FAKTOR_SKENARIO = getattr(kolom_mod, "FAKTOR_SKENARIO", _DEFAULT_SCENARIO_FACTORS)
BASIS_ID_DEFAULT = 1_000_000
TIMESTAMP_FULL_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2}) (\d{2}:\d{2}:\d{2})$")
UNCHANGED_COLUMNS = (
    "tahun",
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
    "storm_name",
    "source_name",
    "event_import_source",
)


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


def write_evidence_log(log_path: Path, scenario: str, command_text: str, output_text: str) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    timestamp_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    branch, commit = _git_metadata()
    header_lines = [
        f"# Kartu T2 (Pemeriksaan Skenario {scenario.upper()}), {timestamp_utc}",
        "# Peran: Data Collection Engineer (M Gus Sairi - 23051204126)",
        f"# Branch/Komit: {branch} @ {commit}",
        f"# Perintah: {command_text}",
        "",
    ]
    log_path.write_text("\n".join(header_lines) + output_text, encoding="utf-8", newline="\n")


def _scan_target_bytes(target_path: Path, source_bytes: bytes) -> dict:
    hasher = hashlib.sha256()
    total_bytes = 0
    has_cr = False
    has_bom = False
    prefix_len = len(source_bytes)
    prefix_chunks: list[bytes] = []
    prefix_collected = 0

    with target_path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            if total_bytes == 0:
                has_bom = chunk.startswith(b"\xef\xbb\xbf")
            if b"\r" in chunk:
                has_cr = True
            hasher.update(chunk)
            if prefix_collected < prefix_len:
                need = prefix_len - prefix_collected
                piece = chunk[:need]
                prefix_chunks.append(piece)
                prefix_collected += len(piece)
            total_bytes += len(chunk)

    return {
        "size_bytes": total_bytes,
        "sha256": hasher.hexdigest(),
        "has_cr": has_cr,
        "has_bom": has_bom,
        "prefix_matches": b"".join(prefix_chunks) == source_bytes,
    }


def verify_scenario(
    scenario: str,
    source_path: Path,
    target_path: Path,
    factor: int | None = None,
    basis_id: int = BASIS_ID_DEFAULT,
) -> tuple[list[tuple[str, bool, str]], dict]:
    if factor is None:
        factor = FAKTOR_SKENARIO[scenario]
    if not source_path.is_file():
        return [("Berkas S1 sumber tersedia", False, f"tidak ditemukan: {source_path}")], {}
    if not target_path.is_file():
        return [(f"Berkas {scenario} target tersedia", False, f"tidak ditemukan: {target_path}")], {}

    source_bytes = source_path.read_bytes()
    with source_path.open("r", encoding="utf-8", newline="") as f_src:
        src_reader = csv.reader(f_src)
        src_header = next(src_reader, None) or []
        if src_header != list(KOLOM_BERSIH):
            return [("Header sumber S1 sesuai KOLOM_BERSIH", False, f"header={src_header[:5]}")], {}
        src_rows = list(src_reader)

    col_idx = {name: i for i, name in enumerate(KOLOM_BERSIH)}
    idx_id = col_idx["event_id"]
    idx_date = col_idx["event_date"]
    idx_year = col_idx["tahun"]
    idx_month = col_idx["bulan"]
    idx_fat = col_idx["fatality_count"]
    idx_country = col_idx["country_code"]
    idx_cat = col_idx["landslide_category"]
    idx_lat = col_idx["latitude"]
    idx_lon = col_idx["longitude"]
    idx_syn = col_idx["is_synthetic"]
    idx_src = col_idx["source_event_id"]
    unchanged_indices = [col_idx[col] for col in UNCHANGED_COLUMNS]

    base_count = len(src_rows)
    expected_rows = base_count * factor
    expected_synthetic = base_count * (factor - 1)

    s1_by_id: dict[str, list[str]] = {}
    s1_meta: dict[str, tuple[str, str, float, float, str]] = {}
    s1_year_counts: Counter[str] = Counter()
    s1_country_counts: Counter[str] = Counter()
    s1_category_counts: Counter[str] = Counter()
    s1_fat_sum = 0
    s1_fat_filled = 0

    for row in src_rows:
        eid = row[idx_id]
        s1_by_id[eid] = row
        date_match = TIMESTAMP_FULL_RE.match(row[idx_date])
        base_year_str = date_match.group(1) if date_match else ""
        base_time_str = date_match.group(4) if date_match else ""
        s1_meta[eid] = (
            base_year_str,
            base_time_str,
            float(row[idx_lat]),
            float(row[idx_lon]),
            row[idx_year],
        )
        s1_year_counts[row[idx_year]] += 1
        s1_country_counts[row[idx_country]] += 1
        s1_category_counts[row[idx_cat]] += 1
        if row[idx_fat] != "":
            s1_fat_sum += int(row[idx_fat])
            s1_fat_filled += 1

    byte_info = _scan_target_bytes(target_path, source_bytes)

    total_rows = 0
    empty_rows = 0
    bad_width_rows = 0
    seen_ids: set[str] = set()
    original_false_count = 0
    original_src_match_count = 0
    synthetic_true_count = 0
    formula_bad_count = 0
    fat_sum = 0
    fat_filled = 0
    fat_invalid = 0
    year_counts: Counter[str] = Counter()
    country_counts: Counter[str] = Counter()
    category_counts: Counter[str] = Counter()
    date_bad_count = 0
    coord_bad_count = 0
    other_cols_bad_count = 0

    with target_path.open("r", encoding="utf-8", newline="") as f_tgt:
        tgt_reader = csv.reader(f_tgt)
        tgt_header = next(tgt_reader, None) or []
        header_ok = tgt_header == list(KOLOM_BERSIH)
        if not header_ok:
            return [(
                "Jumlah baris, header KOLOM_BERSIH, dan format LF",
                False,
                f"header tidak sesuai ({len(tgt_header)} kolom)",
            )], byte_info

        for row in tgt_reader:
            if not row:
                empty_rows += 1
                continue
            if len(row) != len(tgt_header):
                bad_width_rows += 1
                continue

            eid_str = row[idx_id]
            seen_ids.add(eid_str)
            year_counts[row[idx_year]] += 1
            country_counts[row[idx_country]] += 1
            category_counts[row[idx_cat]] += 1

            fat_text = row[idx_fat]
            if fat_text != "":
                try:
                    fat_sum += int(fat_text)
                    fat_filled += 1
                except ValueError:
                    fat_invalid += 1

            if total_rows < base_count:
                if row[idx_syn] == "false":
                    original_false_count += 1
                if row[idx_src] == eid_str:
                    original_src_match_count += 1
            else:
                if row[idx_syn] == "true":
                    synthetic_true_count += 1

                src_str = row[idx_src]
                base_row = s1_by_id.get(src_str)
                if base_row is None:
                    formula_bad_count += 1
                    date_bad_count += 1
                    coord_bad_count += 1
                    other_cols_bad_count += 1
                else:
                    try:
                        eid_int = int(eid_str)
                        src_int = int(src_str)
                        copy_num = eid_int // basis_id
                        if eid_int % basis_id != src_int or not (1 <= copy_num <= factor - 1):
                            formula_bad_count += 1
                    except ValueError:
                        formula_bad_count += 1

                    base_year_str, base_time_str, base_lat, base_lon, base_tahun = s1_meta[src_str]
                    dt_match = TIMESTAMP_FULL_RE.match(row[idx_date])
                    if not dt_match:
                        date_bad_count += 1
                    else:
                        y_str, m_str, d_str, t_str = dt_match.groups()
                        m_int = int(m_str)
                        d_int = int(d_str)
                        try:
                            bulan_int = int(row[idx_month])
                        except ValueError:
                            bulan_int = -1
                        if (
                            y_str != base_year_str
                            or t_str != base_time_str
                            or not (1 <= m_int <= 12)
                            or not (1 <= d_int <= 28)
                            or bulan_int != m_int
                            or row[idx_year] != base_tahun
                        ):
                            date_bad_count += 1

                    try:
                        lat_val = float(row[idx_lat])
                        lon_val = float(row[idx_lon])
                        lon_diff = abs(lon_val - base_lon)
                        circular_lon_diff = min(lon_diff, 360.0 - lon_diff)
                        if (
                            not (-90.0 <= lat_val <= 90.0)
                            or not (-180.0 <= lon_val <= 180.0)
                            or abs(lat_val - base_lat) > 0.50001
                            or circular_lon_diff > 0.50001
                        ):
                            coord_bad_count += 1
                    except ValueError:
                        coord_bad_count += 1

                    for u_idx in unchanged_indices:
                        if row[u_idx] != base_row[u_idx]:
                            other_cols_bad_count += 1
                            break

            total_rows += 1

    duplicates = total_rows - len(seen_ids)
    expected_fat_sum = s1_fat_sum * factor
    expected_fat_filled = s1_fat_filled * factor

    expected_years = {k: v * factor for k, v in s1_year_counts.items()}
    expected_countries = {k: v * factor for k, v in s1_country_counts.items()}
    expected_categories = {k: v * factor for k, v in s1_category_counts.items()}

    checks = [
        (
            f"Jumlah baris {expected_rows:,} dan format LF UTF-8",
            (
                total_rows == expected_rows
                and empty_rows == 0
                and bad_width_rows == 0
                and not byte_info["has_cr"]
                and not byte_info["has_bom"]
            ),
            f"baris={total_rows}, kosong={empty_rows}, salah_kolom={bad_width_rows}, cr={byte_info['has_cr']}",
        ),
        (
            "event_id unik tanpa duplikat",
            len(seen_ids) == expected_rows and duplicates == 0,
            f"unik={len(seen_ids)}, duplikat={duplicates}",
        ),
        (
            f"{base_count:,} baris pertama identik byte dengan S1",
            (
                byte_info["prefix_matches"]
                and original_false_count == base_count
                and original_src_match_count == base_count
            ),
            f"prefix_identik={byte_info['prefix_matches']}, false={original_false_count}, src_match={original_src_match_count}",
        ),
        (
            f"Rumus salinan event_id (basis {basis_id:,})",
            total_rows == expected_rows and formula_bad_count == 0,
            f"pelanggaran={formula_bad_count}",
        ),
        (
            f"is_synthetic true pada {expected_synthetic:,} baris salinan",
            original_false_count == base_count and synthetic_true_count == expected_synthetic,
            f"asli_false={original_false_count}, salinan_true={synthetic_true_count}",
        ),
        (
            f"Total korban jiwa {expected_fat_sum:,} ({factor}x S1)",
            fat_invalid == 0 and fat_filled == expected_fat_filled and fat_sum == expected_fat_sum,
            f"terisi={fat_filled}, total={fat_sum}, invalid={fat_invalid}",
        ),
        (
            f"Sebaran per tahun, country_code, landslide_category tepat {factor}x S1",
            (
                dict(year_counts) == expected_years
                and dict(country_counts) == expected_countries
                and dict(category_counts) == expected_categories
            ),
            (
                f"tahun_ok={dict(year_counts) == expected_years}, "
                f"negara_ok={dict(country_counts) == expected_countries}, "
                f"kategori_ok={dict(category_counts) == expected_categories}"
            ),
        ),
        (
            "Tanggal salinan dalam tahun/jam sama, hari 1-28, dan bulan terbarui",
            total_rows == expected_rows and date_bad_count == 0,
            f"pelanggaran={date_bad_count}",
        ),
        (
            "Koordinat salinan dalam batas dan geseran <= 0.5 derajat",
            total_rows == expected_rows and coord_bad_count == 0,
            f"pelanggaran={coord_bad_count}",
        ),
        (
            "16 kolom lain identik dengan baris asal",
            total_rows == expected_rows and other_cols_bad_count == 0,
            f"pelanggaran={other_cols_bad_count}",
        ),
    ]

    meta = {
        "size_bytes": byte_info["size_bytes"],
        "sha256": byte_info["sha256"],
        "total_rows": total_rows,
        "total_fatalities": fat_sum,
        "duplicates": duplicates,
    }
    return checks, meta


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Periksa invarian dataset skenario S2-S4 terhadap S1 (C12).")
    parser.add_argument(
        "--skenario",
        required=True,
        choices=[k for k in sorted(FAKTOR_SKENARIO.keys()) if k != "s1"],
        help="Nama skenario yang diperiksa.",
    )
    parser.add_argument("--sumber", type=Path, default=ROOT_DIR / "data" / "generated" / "s1.csv", help="Jalur CSV bersih S1.")
    parser.add_argument("--target", type=Path, default=None, help="Jalur CSV skenario target (bawaan data/generated/{skenario}.csv).")
    parser.add_argument("--basis-id", type=int, default=BASIS_ID_DEFAULT, help="Basis nomor salinan (bawaan 1.000.000).")
    parser.add_argument("--log", type=Path, default=None, help="Simpan hasil pemeriksaan ke log bukti (tidak boleh di results/).")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    source_path = resolve_repo_path(args.sumber)
    target_path = resolve_repo_path(args.target) if args.target is not None else ROOT_DIR / "data" / "generated" / f"{args.skenario}.csv"
    log_path = resolve_repo_path(args.log) if args.log is not None else None

    if log_path is not None and is_inside_results(log_path):
        print("Kesalahan: --log tidak boleh ditulis ke folder results/.", file=sys.stderr)
        return 2

    buffer = io.StringIO()

    def emit(line: str) -> None:
        print(line)
        buffer.write(line + "\n")

    emit(f"Skenario          : {args.skenario} ({FAKTOR_SKENARIO[args.skenario]}x)")
    emit(f"Sumber S1         : {source_path}")
    emit(f"Berkas target     : {target_path}")

    checks, meta = verify_scenario(args.skenario, source_path, target_path, basis_id=args.basis_id)
    if meta:
        size_mb = meta["size_bytes"] / (1024 * 1024)
        emit(f"Ukuran target     : {meta['size_bytes']:,} byte ({size_mb:.2f} MB)")
        emit(f"SHA-256 target    : {meta['sha256']}")

    for name, passed, detail in checks:
        tag = "LULUS" if passed else "GAGAL"
        emit(f"[ {tag} ] {name} ({detail})")

    all_passed = all(passed for _, passed, _ in checks)
    emit(f"KESIMPULAN periksa_skenario {args.skenario}: {'LULUS' if all_passed else 'GAGAL'}")

    if log_path is not None:
        cmd_str = " ".join(["python", "scripts/data/periksa_skenario.py", *(argv if argv is not None else sys.argv[1:])])
        write_evidence_log(log_path, args.skenario, cmd_str, buffer.getvalue())

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
