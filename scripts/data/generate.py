import argparse
import csv
import hashlib
import random
import re
import sys
from collections import Counter
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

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
TIMESTAMP_SPLIT_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2}) (.*)$")


def shift_coordinate(value_str: str, max_delta: float, rng: random.Random, coord_type: str) -> str:
    val = float(value_str)
    shifted = val + rng.uniform(-max_delta, max_delta)
    if coord_type == "lon":
        if shifted > 180.0:
            shifted -= 360.0
        elif shifted < -180.0:
            shifted += 360.0
    else:
        shifted = max(-90.0, min(90.0, shifted))
    return f"{shifted:.5f}"


def shift_timestamp(date_str: str, rng: random.Random) -> tuple[str, str]:
    match = TIMESTAMP_SPLIT_RE.match(date_str)
    if not match:
        raise ValueError(f"Format event_date tidak valid: {date_str!r}")
    year, _, _, time_part = match.groups()
    new_month = rng.randint(1, 12)
    new_day = rng.randint(1, 28)
    return f"{year}-{new_month:02d}-{new_day:02d} {time_part}", str(new_month)


def compute_sha256_streaming(file_path: Path) -> tuple[int, str]:
    hasher = hashlib.sha256()
    total_bytes = 0
    with file_path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            hasher.update(chunk)
            total_bytes += len(chunk)
    return total_bytes, hasher.hexdigest()


def generate_dataset(
    source_path: Path,
    output_path: Path,
    factor: int,
    seed: int,
    basis_id: int = BASIS_ID_DEFAULT,
    use_legacy_formula: bool = False,
) -> dict:
    if factor < 1:
        raise ValueError("Faktor skenario minimal 1.")
    if source_path.resolve() == output_path.resolve():
        raise ValueError("Jalur keluaran tidak boleh sama dengan jalur sumber.")

    source_bytes = source_path.read_bytes()
    if b"\r" in source_bytes:
        raise ValueError("CSV sumber mengandung karakter CR (harus LF).")
    if not source_bytes.endswith(b"\n"):
        raise ValueError("CSV sumber harus diakhiri newline LF.")

    with source_path.open("r", encoding="utf-8", newline="") as f_in:
        reader = csv.reader(f_in)
        header = next(reader, None)
        if header != list(KOLOM_BERSIH):
            raise ValueError(f"Header CSV sumber tidak sesuai KOLOM_BERSIH: {header}")
        base_rows = list(reader)

    if not base_rows:
        raise ValueError("CSV sumber tidak berisi record data.")

    col_idx = {name: i for i, name in enumerate(KOLOM_BERSIH)}
    idx_id = col_idx["event_id"]
    idx_date = col_idx["event_date"]
    idx_year = col_idx["tahun"]
    idx_month = col_idx["bulan"]
    idx_fat = col_idx["fatality_count"]
    idx_lat = col_idx["latitude"]
    idx_lon = col_idx["longitude"]
    idx_syn = col_idx["is_synthetic"]
    idx_src = col_idx["source_event_id"]

    base_count = len(base_rows)
    base_ids = [int(row[idx_id]) for row in base_rows]
    if not use_legacy_formula and max(base_ids) >= basis_id:
        raise ValueError("basis_id harus lebih besar dari event_id asli terbesar.")

    seen_ids: set[str] = set()
    base_fatalities = 0
    year_counts: Counter[str] = Counter()
    for row in base_rows:
        seen_ids.add(row[idx_id])
        if row[idx_fat] != "":
            base_fatalities += int(row[idx_fat])
        year_counts[row[idx_year]] += 1

    total_fatalities = base_fatalities
    rng = random.Random(seed)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(source_bytes)

    with output_path.open("a", encoding="utf-8", newline="") as f_out:
        writer = csv.writer(f_out, lineterminator="\n")
        for k in range(1, factor):
            for row in base_rows:
                out_row = list(row)
                eid_base = int(row[idx_id])
                out_row[idx_lat] = shift_coordinate(row[idx_lat], 0.5, rng, "lat")
                out_row[idx_lon] = shift_coordinate(row[idx_lon], 0.5, rng, "lon")
                shifted_date, shifted_month = shift_timestamp(row[idx_date], rng)
                out_row[idx_date] = shifted_date
                out_row[idx_month] = shifted_month
                synthetic_eid = str(eid_base * 1000 + k) if use_legacy_formula else str(eid_base + k * basis_id)
                out_row[idx_id] = synthetic_eid
                out_row[idx_syn] = "true"
                out_row[idx_src] = str(eid_base)

                seen_ids.add(synthetic_eid)
                if row[idx_fat] != "":
                    total_fatalities += int(row[idx_fat])
                year_counts[row[idx_year]] += 1
                writer.writerow(out_row)

    size_bytes, sha256_hex = compute_sha256_streaming(output_path)
    total_rows = base_count * factor
    target_fatalities = base_fatalities * factor
    duplicates = total_rows - len(seen_ids)

    print(f"Membaca {base_count:,} record bersih dari: {source_path}")
    print(f" - Berkas keluaran     : {output_path}")
    print(f" - Ukuran berkas       : {size_bytes:,} byte ({size_bytes / (1024 * 1024):.2f} MB)")
    print(f" - SHA-256             : {sha256_hex}")
    print(f" - Total baris         : {total_rows:,} (diharapkan: {total_rows:,})")
    print(f" - Event ID unik       : {len(seen_ids):,} (duplikat: {duplicates})")
    print(f" - Total korban jiwa   : {total_fatalities:,} (target invarian: {target_fatalities:,})")
    print(f" - Variasi tahun       : {len(year_counts)} tahun partisi")

    if not use_legacy_formula:
        assert len(seen_ids) == total_rows, f"Terdapat duplikasi event_id: {duplicates}"
        assert total_fatalities == target_fatalities, f"Total korban tidak invarian: {total_fatalities} != {target_fatalities}"

    return {
        "ukuran_byte": size_bytes,
        "sha256": sha256_hex,
        "total_baris": total_rows,
        "total_korban": total_fatalities,
        "event_id_unik": len(seen_ids),
        "duplikat": duplicates,
        "variasi_tahun": len(year_counts),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Generator dataset sintetis GLC skema 23 kolom (S1-S4).")
    parser.add_argument("--skenario", choices=sorted(FAKTOR_SKENARIO.keys()), default="s2", help="Nama skenario volume.")
    parser.add_argument("--faktor", type=int, default=None, help="Faktor kelipatan volume (opsional, mengikuti --skenario).")
    parser.add_argument("--seed", type=int, default=42, help="Benih acak tetap.")
    parser.add_argument("--sumber", type=Path, default=ROOT_DIR / "data" / "generated" / "s1.csv", help="Jalur CSV bersih S1.")
    parser.add_argument("--output", type=Path, default=None, help="Jalur CSV keluaran (bawaan data/generated/{skenario}.csv).")
    parser.add_argument("--basis-id", type=int, default=BASIS_ID_DEFAULT, help="Basis nomor salinan (bawaan 1.000.000).")
    parser.add_argument("--muat-ulang", action="store_true", help="Timpa berkas keluaran bila sudah ada.")
    parser.add_argument("--rumus-lama-uji-gagal", action="store_true", help="Gunakan rumus lama x 1000 + k untuk uji gagal.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    factor = args.faktor if args.faktor is not None else FAKTOR_SKENARIO[args.skenario]
    output_path = args.output if args.output is not None else ROOT_DIR / "data" / "generated" / f"{args.skenario}.csv"
    source_path = args.sumber if args.sumber.is_absolute() else ROOT_DIR / args.sumber
    resolved_output = output_path if output_path.is_absolute() else ROOT_DIR / output_path

    generate_dataset(
        source_path=source_path,
        output_path=resolved_output,
        factor=factor,
        seed=args.seed,
        basis_id=args.basis_id,
        use_legacy_formula=args.rumus_lama_uji_gagal,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
