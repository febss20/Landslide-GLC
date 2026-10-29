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

from common.kolom import KOLOM_ASLI, JUMLAH_KOLOM, JUMLAH_RECORD_DIHARAPKAN


BASIS_ID_DEFAULT = 1_000_000


def pergeseran_koordinat(nilai_str, batas_derajat, rng, jenis):
    """Geser koordinat acak paling jauh batas_derajat, lalu jaga tetap dalam rentang valid.

    jenis "lon": nilai di luar -180..180 dibungkus (180,3 menjadi -179,7).
    jenis "lat": nilai di luar -90..90 dipotong ke batasnya.
    """
    try:
        val = float(nilai_str)
        delta = rng.uniform(-batas_derajat, batas_derajat)
        baru = val + delta
        if jenis == "lon":
            if baru > 180:
                baru -= 360
            elif baru < -180:
                baru += 360
        else:
            baru = max(-90.0, min(90.0, baru))
        return f"{baru:.5f}"
    except (ValueError, TypeError):
        return nilai_str


def pergeseran_tanggal(tanggal_str, rng):
    pola = re.match(r"^(\d{2})/(\d{2})/(\d{4})(.*)$", tanggal_str)
    if not pola:
        return tanggal_str

    tahun = pola.group(3)
    sisa_waktu = pola.group(4)
    bulan_baru = rng.randint(1, 12)
    hari_baru = rng.randint(1, 28)
    return f"{bulan_baru:02d}/{hari_baru:02d}/{tahun}{sisa_waktu}"


def generate_dataset(jalur_sumber, jalur_luaran, faktor, seed, basis_id=BASIS_ID_DEFAULT):
    rng = random.Random(seed)
    jalur_luaran.parent.mkdir(parents=True, exist_ok=True)

    with jalur_sumber.open("r", encoding="utf-8", newline="") as f_in:
        pembaca = csv.reader(f_in)
        header = next(pembaca, None)
        if not header:
            raise ValueError("CSV sumber kosong.")

        idx_kolom = {kolom: i for i, kolom in enumerate(header)}
        idx_id = idx_kolom["event_id"]
        idx_lat = idx_kolom["latitude"]
        idx_lon = idx_kolom["longitude"]
        idx_date = idx_kolom["event_date"]
        idx_korban = idx_kolom["fatality_count"]

        baris_asli = list(pembaca)

    total_asli = len(baris_asli)
    print(f"Membaca {total_asli} record asli dari: {jalur_sumber}")

    if max(int(b[idx_id]) for b in baris_asli) >= basis_id:
        raise ValueError("basis_id harus lebih besar dari event_id asli terbesar.")
    if faktor < 1:
        raise ValueError("faktor minimal 1.")

    himpunan_id = set()
    total_korban = 0
    pencacah_tahun = Counter()
    pola_tahun = re.compile(r"^\d{2}/\d{2}/(\d{4})")

    with jalur_luaran.open("w", encoding="utf-8", newline="") as f_out:
        penulis = csv.writer(f_out, lineterminator="\n")
        penulis.writerow(KOLOM_ASLI)

        for baris in baris_asli:
            baris_map = {kolom: baris[idx_kolom[kolom]] for kolom in KOLOM_ASLI}
            eid = baris_map["event_id"]
            himpunan_id.add(eid)

            teks_k = baris_map["fatality_count"]
            if teks_k != "":
                total_korban += int(float(teks_k))

            m_thn = pola_tahun.match(baris_map["event_date"])
            if m_thn:
                pencacah_tahun[m_thn.group(1)] += 1

            penulis.writerow([baris_map[kolom] for kolom in KOLOM_ASLI])

        korban_asli = total_korban

        for k in range(1, faktor):
            for baris in baris_asli:
                baris_map = {kolom: baris[idx_kolom[kolom]] for kolom in KOLOM_ASLI}
                eid_asli = int(baris_map["event_id"])
                eid_sintetis = str(eid_asli + k * basis_id)
                baris_map["event_id"] = eid_sintetis
                himpunan_id.add(eid_sintetis)

                baris_map["latitude"] = pergeseran_koordinat(baris_map["latitude"], 0.5, rng, "lat")
                baris_map["longitude"] = pergeseran_koordinat(baris_map["longitude"], 0.5, rng, "lon")
                baris_map["event_date"] = pergeseran_tanggal(baris_map["event_date"], rng)

                teks_k = baris_map["fatality_count"]
                if teks_k != "":
                    total_korban += int(float(teks_k))

                m_thn = pola_tahun.match(baris_map["event_date"])
                if m_thn:
                    pencacah_tahun[m_thn.group(1)] += 1

                penulis.writerow([baris_map[kolom] for kolom in KOLOM_ASLI])

    konten_bytes = jalur_luaran.read_bytes()
    ukuran_byte = len(konten_bytes)
    sha256_s2 = hashlib.sha256(konten_bytes).hexdigest()

    total_baris_dihasilkan = total_asli * faktor
    target_korban = korban_asli * faktor

    print("\nHasil Pembangkitan Data:")
    print(f" - Berkas keluaran     : {jalur_luaran}")
    print(f" - Ukuran berkas       : {ukuran_byte:,} byte ({ukuran_byte / (1024 * 1024):.2f} MB)")
    print(f" - SHA-256 S2          : {sha256_s2}")
    print(f" - Total baris         : {total_baris_dihasilkan:,} (diharapkan: {total_baris_dihasilkan:,})")
    print(f" - Event ID unik       : {len(himpunan_id):,} (duplikat: {total_baris_dihasilkan - len(himpunan_id)})")
    print(f" - Total korban jiwa   : {total_korban:,} (target invarian: {target_korban:,})")
    print(f" - Variasi tahun       : {len(pencacah_tahun)} tahun partisi")

    assert len(himpunan_id) == total_baris_dihasilkan, "Terdapat duplikasi event_id!"
    assert total_korban == target_korban, f"Total korban tidak invarian: {total_korban} != {target_korban}"

    return {
        "ukuran_byte": ukuran_byte,
        "sha256": sha256_s2,
        "total_baris": total_baris_dihasilkan,
        "total_korban": total_korban,
        "event_id_unik": len(himpunan_id),
        "variasi_tahun": len(pencacah_tahun),
    }


def main():
    parser = argparse.ArgumentParser(description="Prototipe UAS: generator dataset sintetis GLC (S2 = 10x). Tidak dipakai pada tahap UTS.")
    parser.add_argument(
        "--sumber",
        type=Path,
        default=ROOT_DIR / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv",
        help="Jalur CSV mentah S1.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT_DIR / "data" / "generated" / "glc_s2.csv",
        help="Jalur CSV luaran sintetis.",
    )
    parser.add_argument(
        "--faktor",
        type=int,
        default=10,
        help="Faktor kelipatan skala volume (default: 10 untuk S2).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Seed generator acak tetap.",
    )
    parser.add_argument(
        "--basis-id",
        type=int,
        default=BASIS_ID_DEFAULT,
        help="Basis nomor salinan. event_id salinan = event_id asli + k x basis (default 1.000.000, sesuai Rancangan).",
    )
    args = parser.parse_args()

    generate_dataset(args.sumber, args.output, args.faktor, args.seed, args.basis_id)


if __name__ == "__main__":
    main()
