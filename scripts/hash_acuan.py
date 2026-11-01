import argparse
import csv
import hashlib
import sys
from collections import Counter
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from common.kolom import KOLOM_ASLI, JUMLAH_RECORD_DIHARAPKAN

PEMISAH_HASH = "\x1f"
MULTILINE_IDS = {"955", "4713", "7148", "10276", "10799", "10568", "10979"}


def hitung_hash_record(baris_map):
    nilai_terurut = [baris_map.get(kolom, "") for kolom in KOLOM_ASLI]
    string_gabung = PEMISAH_HASH.join(nilai_terurut)
    return hashlib.sha256(string_gabung.encode("utf-8")).hexdigest()


def temukan_berkas_csv(jalur):
    jalur_path = Path(jalur)
    if jalur_path.is_file():
        return [jalur_path]
    if jalur_path.is_dir():
        daftar_part = sorted(jalur_path.glob("part-*.csv"))
        if not daftar_part:
            daftar_part = sorted(jalur_path.glob("*.csv"))
        return daftar_part
    raise FileNotFoundError(f"Jalur tidak ditemukan: {jalur}")


def periksa_header(header, nama_berkas):
    """Header harus berisi tepat 31 kolom asli. Urutan boleh berbeda, sama seperti benchmark/cek_roundtrip.py."""
    masalah = []
    if len(header) != len(set(header)):
        ganda = sorted(k for k, n in Counter(header).items() if n > 1)
        masalah.append(f"{nama_berkas}: nama kolom ganda {ganda}")
    hilang = [k for k in KOLOM_ASLI if k not in header]
    ekstra = [k for k in header if k not in KOLOM_ASLI]
    if hilang:
        masalah.append(f"{nama_berkas}: kolom hilang {hilang}")
    if ekstra:
        masalah.append(f"{nama_berkas}: kolom ekstra atau nama salah {ekstra}")
    return masalah


def baca_csv_sebagai_kamus(daftar_berkas):
    """Mengembalikan (hash per event_id, deskripsi record multiline, id ganda, temuan struktur).

    `temuan` berisi masalah yang membuat pemeriksaan GAGAL: header bukan tepat 31 kolom asli, header antar-part
    berbeda, baris kosong, dan jumlah kolom yang tidak sama dengan header. Baris bermasalah tidak dihitung hash-nya.
    """
    semua_record = {}
    record_multiline = {}
    id_ganda = []
    temuan = []
    header_pertama = None

    for berkas in daftar_berkas:
        with berkas.open(mode="r", encoding="utf-8", newline="") as f:
            pembaca = csv.reader(f)
            header = next(pembaca, None)
            if not header:
                temuan.append(f"{berkas.name}: berkas kosong, tidak ada header")
                continue

            masalah_header = periksa_header(header, berkas.name)
            temuan.extend(masalah_header)
            if header_pertama is None:
                header_pertama = header
            elif header != header_pertama:
                temuan.append(f"{berkas.name}: header berbeda dari part pertama")
            if masalah_header:
                continue

            indeks_kolom = {nama: idx for idx, nama in enumerate(header)}
            indeks_id = indeks_kolom["event_id"]

            for baris in pembaca:
                if not baris:
                    temuan.append(f"{berkas.name}: baris kosong di baris fisik {pembaca.line_num}")
                    continue
                if len(baris) != len(header):
                    temuan.append(
                        f"{berkas.name}: jumlah kolom salah di baris fisik {pembaca.line_num}: {len(baris)} dari {len(header)}"
                    )
                    continue
                baris_map = {nama: baris[idx] for nama, idx in indeks_kolom.items()}
                eid = baris[indeks_id]
                h_rec = hitung_hash_record(baris_map)
                if eid in semua_record:
                    id_ganda.append(eid)
                semua_record[eid] = h_rec

                if eid in MULTILINE_IDS:
                    record_multiline[eid] = baris_map.get("event_description", "")

    return semua_record, record_multiline, id_ganda, temuan


def buat_hash_acuan(jalur_sumber, jalur_luaran):
    print(f"Membaca CSV sumber dari: {jalur_sumber}")
    berkas_list = temukan_berkas_csv(jalur_sumber)
    semua_record, record_multiline, id_ganda, temuan = baca_csv_sebagai_kamus(berkas_list)
    if temuan:
        print(f"Kesalahan: struktur sumber bermasalah, hash acuan tidak boleh dibuat: {temuan[:5]}", file=sys.stderr)
        sys.exit(1)
    if id_ganda:
        print(f"Kesalahan: sumber memuat event_id ganda ({len(id_ganda)}), hash acuan tidak boleh dibuat.", file=sys.stderr)
        sys.exit(1)

    jumlah_terbaca = len(semua_record)
    print(f"Total record diproses: {jumlah_terbaca}")
    if jumlah_terbaca != JUMLAH_RECORD_DIHARAPKAN:
        print(f"Peringatan: Jumlah baris ({jumlah_terbaca}) berbeda dari acuan ({JUMLAH_RECORD_DIHARAPKAN})", file=sys.stderr)

    jalur_luaran.parent.mkdir(parents=True, exist_ok=True)
    with jalur_luaran.open(mode="w", encoding="utf-8", newline="") as f:
        penulis = csv.writer(f)
        penulis.writerow(["event_id", "sha256"])
        for eid in sorted(semua_record.keys(), key=lambda x: int(x) if x.isdigit() else x):
            penulis.writerow([eid, semua_record[eid]])

    print(f"Berkas hash acuan berhasil ditulis ke: {jalur_luaran}")
    print(f"Record multiline terverifikasi: {len(record_multiline)}/7 record")


def periksa_ekspor(jalur_ekspor, jalur_acuan):
    print(f"1. Memuat hash acuan dari: {jalur_acuan}")
    if not jalur_acuan.exists():
        print(f"Kesalahan: Berkas acuan {jalur_acuan} tidak ditemukan.", file=sys.stderr)
        sys.exit(1)

    hash_acuan = {}
    with jalur_acuan.open(mode="r", encoding="utf-8", newline="") as f:
        pembaca = csv.reader(f)
        next(pembaca, None)
        for baris in pembaca:
            if baris:
                hash_acuan[baris[0]] = baris[1]

    print(f"2. Membaca data ekspor dari: {jalur_ekspor}")
    berkas_list = temukan_berkas_csv(jalur_ekspor)
    semua_ekspor, ml_ekspor, ganda_ekspor, temuan = baca_csv_sebagai_kamus(berkas_list)

    total_acuan = len(hash_acuan)
    total_ekspor = len(semua_ekspor)
    print(f"Jumlah baris: Ekspor={total_ekspor:,} vs Acuan={total_acuan:,}")

    cocok = 0
    beda_hash = 0
    hilang = 0

    for eid, h_ref in hash_acuan.items():
        if eid not in semua_ekspor:
            hilang += 1
        elif semua_ekspor[eid] == h_ref:
            cocok += 1
        else:
            beda_hash += 1

    baris_ekstra = total_ekspor - (cocok + beda_hash)

    print("\nHasil Pemeriksaan Hash:")
    print(f" - Cocok sempurna : {cocok:,} record")
    print(f" - Hash berbeda   : {beda_hash:,} record")
    print(f" - Record hilang   : {hilang:,} record")
    print(f" - Record ekstra   : {baris_ekstra:,} record")
    print(f" - event_id ganda  : {len(ganda_ekspor):,} baris")
    print(f" - Masalah struktur: {len(temuan):,}" + (" (header, baris kosong, atau jumlah kolom)" if temuan else ""))
    for masalah in temuan[:5]:
        print(f"   * {masalah}")

    ml_cocok = 0
    for eid in sorted(MULTILINE_IDS, key=int):
        deskripsi = ml_ekspor.get(eid, "")
        ada_nl = "\n" in deskripsi
        status_hash = "OK" if semua_ekspor.get(eid) == hash_acuan.get(eid) else "BEDA"
        if ada_nl and status_hash == "OK":
            ml_cocok += 1
        print(f" - Multiline ID {eid:>5}: Newline={ada_nl} | Hash={status_hash}")

    print(f"\nVerifikasi Record Multiline: {ml_cocok}/7 record sempurna.")

    lulus = cocok == total_acuan and beda_hash == 0 and hilang == 0 and baris_ekstra == 0 and not ganda_ekspor and not temuan and ml_cocok == 7
    if lulus:
        print("\nKesimpulan: LULUS (Semua baris dan record multiline identik).")
        sys.exit(0)
    else:
        print("\nKesimpulan: GAGAL (Ditemukan selisih pada data ekspor).", file=sys.stderr)
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(description="Pembuat dan pemeriksa hash acuan per baris S1 NASA GLC.")
    subparsers = parser.add_subparsers(dest="mode", help="Mode operasi")

    p_buat = subparsers.add_parser("buat", help="Buat berkas hash acuan dari CSV sumber.")
    p_buat.add_argument(
        "--sumber",
        type=Path,
        default=ROOT_DIR / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv",
        help="Jalur berkas CSV sumber.",
    )
    p_buat.add_argument(
        "--output",
        type=Path,
        default=ROOT_DIR / "data" / "acuan" / "hash_baris_s1.csv",
        help="Jalur berkas luaran hash acuan.",
    )

    p_cek = subparsers.add_parser("periksa", help="Periksa data ekspor terhadap hash acuan.")
    p_cek.add_argument(
        "--ekspor",
        type=Path,
        required=True,
        help="Jalur berkas atau folder ekspor CSV.",
    )
    p_cek.add_argument(
        "--acuan",
        type=Path,
        default=ROOT_DIR / "data" / "acuan" / "hash_baris_s1.csv",
        help="Jalur berkas hash acuan.",
    )

    args = parser.parse_args()

    if args.mode == "buat" or args.mode is None:
        sumber = getattr(args, "sumber", ROOT_DIR / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv")
        output = getattr(args, "output", ROOT_DIR / "data" / "acuan" / "hash_baris_s1.csv")
        buat_hash_acuan(sumber, output)
    elif args.mode == "periksa":
        periksa_ekspor(args.ekspor, args.acuan)


if __name__ == "__main__":
    main()
