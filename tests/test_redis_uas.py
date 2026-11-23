"""Uji unit fungsi murni T6 (redis/muat_uas.py) tanpa Spark dan tanpa layanan Redis."""
import importlib.util
import io
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmark import catat

ROOT = Path(__file__).resolve().parents[1]


def muat_modul(nama: str, jalur: Path):
    # Muat langsung dari berkas karena folder redis/ tidak punya __init__.py (D11).
    spec = importlib.util.spec_from_file_location(nama, jalur)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


MOD = muat_modul("redis_muat_uas_uji", ROOT / "redis" / "muat_uas.py")


class RedisTiruan:
    """Tiruan ringan untuk menguji tulis_dari_iterator dan hapus_kunci_versi tanpa server Redis."""
    def __init__(self, used_memory: int = 1000):
        self.hashes = {}
        self.zsets = {}
        self.used_memory = used_memory

    def pipeline(self, transaction=False):
        return PipaTiruan(self)

    def info(self, section=None):
        return {"used_memory": self.used_memory}

    def scan_iter(self, match="*", count=1000):
        prefix = match.rstrip("*")
        semua = list(self.hashes) + list(self.zsets)
        for k in semua:
            if k.startswith(prefix):
                yield k

    def unlink(self, *kunci):
        n = 0
        for k in kunci:
            if k in self.hashes:
                del self.hashes[k]
                n += 1
            if k in self.zsets:
                del self.zsets[k]
                n += 1
        return n


class PipaTiruan:
    def __init__(self, induk: RedisTiruan):
        self.induk = induk
        self.antrean = []

    def hset(self, nama, mapping):
        self.antrean.append(("hset", nama, dict(mapping)))

    def zadd(self, nama, mapping):
        self.antrean.append(("zadd", nama, dict(mapping)))

    def execute(self):
        for op, nama, mapping in self.antrean:
            if op == "hset":
                self.induk.hashes.setdefault(nama, {}).update(mapping)
            elif op == "zadd":
                self.induk.zsets.setdefault(nama, {}).update(mapping)
        self.antrean.clear()


class UjiRedisUas(unittest.TestCase):
    def test_tolak_db_nol(self):
        with self.assertRaises(ValueError):
            MOD.validasi_db_uas(0)
        with self.assertRaises(ValueError):
            MOD.validasi_db_uas(-1)
        MOD.validasi_db_uas(1)
        MOD.validasi_db_uas(2)

        with patch.object(MOD.config, "REDIS_DB_UAS", 0), redirect_stdout(io.StringIO()):
            kode = MOD.main(["--skenario", "s1", "--versi", "0"])
        self.assertEqual(kode, 2)

    def test_buat_mapping_ev_abaikan_kosong_dan_simpan_nol(self):
        baris = {
            "event_id": 4924,
            "tanggal_str": "2013-06-16 00:00:00",
            "tahun": 2013,
            "country_code": None,
            "country_name": "",
            "landslide_category": "landslide",
            "landslide_trigger": None,
            "landslide_size": "catastrophic",
            "fatality_count": 0,
            "latitude": 30.7352,
            "longitude": 79.0669,
            "event_title": "Uji judul",
        }
        ev = MOD.buat_mapping_ev(baris)
        self.assertNotIn("kode", ev)
        self.assertNotIn("negara", ev)
        self.assertNotIn("pemicu", ev)
        self.assertEqual(ev["korban"], "0")
        self.assertEqual(ev["judul"], "Uji judul")
        self.assertEqual(ev["tanggal"], "2013-06-16 00:00:00")

    def test_tulis_dari_iterator_dan_hapus_versi(self):
        r = RedisTiruan(used_memory=500_000)
        baris = [
            {
                "event_id": 10,
                "tanggal_str": "2010-07-01 12:00:00",
                "epoch_utc": 1277985600,
                "tahun": 2010,
                "country_code": "ID",
                "country_name": "Indonesia",
                "landslide_category": "landslide",
                "landslide_trigger": "rain",
                "landslide_size": "medium",
                "fatality_count": 5,
                "latitude": -6.2,
                "longitude": 106.8,
                "event_title": "Satu",
            },
            {
                "event_id": 20,
                "tanggal_str": "2010-07-02 00:00:00",
                "epoch_utc": 1278028800,
                "tahun": 2010,
                "country_code": None,
                "country_name": None,
                "landslide_category": "mudslide",
                "landslide_trigger": None,
                "landslide_size": "small",
                "fatality_count": None,
                "latitude": 0.0,
                "longitude": 0.0,
                "event_title": "Dua",
            },
        ]
        n, berkorban = MOD.tulis_dari_iterator(r, 0, baris)
        self.assertEqual((n, berkorban), (2, 1))
        self.assertEqual(r.hashes["glc:v0:country:ID"], {"jumlah": "1", "korban": "5", "pemicu:rain": "1"})
        self.assertEqual(r.hashes["glc:v0:country:XX"], {"jumlah": "1", "korban": "0", "pemicu:kosong": "1"})
        self.assertEqual(r.zsets["glc:v0:top:fatal"], {"10": 5.0})
        self.assertEqual(r.zsets["glc:v0:recent:XX"], {"20": 1278028800.0})

        dihapus = MOD.hapus_kunci_versi(r, 0)
        self.assertGreater(dihapus, 0)
        self.assertEqual(len(r.hashes), 0)
        self.assertEqual(len(r.zsets), 0)

    def test_batas_memori_menghentikan_muat(self):
        r = RedisTiruan(used_memory=MOD.BATAS_MEMORI_BYTE + 1)
        with self.assertRaises(MemoryError):
            MOD.periksa_batas_memori(r)

    def test_agregat_non_s1_dan_log_di_results_ditolak(self):
        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e1:
            MOD.main(["--skenario", "s4", "--versi", "0", "--agregat"])
        self.assertEqual(e1.exception.code, 2)

        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e2:
            MOD.main(["--skenario", "s4", "--versi", "0", "--log", "results/salah.log"])
        self.assertEqual(e2.exception.code, 2)

    def test_periksa_ukuran_csv(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(catat, "RESULTS_DIR", Path(tmp)):
            catat.tambah_baris("ukuran.csv", {
                "waktu_utc": "2026-11-21T03:00:00Z",
                "skenario": "s4",
                "storage": "redis",
                "tahap": "v0",
                "byte_data": "",
                "byte_log": "",
                "byte_total": 850000000,
                "jumlah_file": "",
                "jumlah_kunci": 1103583,
                "byte_csv_sumber": 610600567,
                "rasio_csv": "1.392072",
            })
            ok, _ = MOD.periksa_ukuran_csv(Path(tmp) / "ukuran.csv", "s4", "v0")
            self.assertTrue(ok)
            ok_lain, _ = MOD.periksa_ukuran_csv(Path(tmp) / "ukuran.csv", "s1", "v0")
            self.assertFalse(ok_lain)

    def test_interupsi_tengah_muat_tidak_mengubah_current(self):
        r = RedisTiruan(used_memory=500_000)
        r.hashes["glc:current_sentinel"] = {"v": "tetap"}

        def iterator_terputus():
            yield {
                "event_id": 10,
                "tanggal_str": "2010-07-01 12:00:00",
                "epoch_utc": 1277985600,
                "tahun": 2010,
                "country_code": "ID",
                "country_name": "Indonesia",
                "landslide_category": "landslide",
                "landslide_trigger": "rain",
                "landslide_size": "medium",
                "fatality_count": 5,
                "latitude": -6.2,
                "longitude": 106.8,
                "event_title": "Satu",
            }
            raise KeyboardInterrupt("simulasi Ctrl+C")

        with self.assertRaises(KeyboardInterrupt):
            MOD.tulis_dari_iterator(r, 0, iterator_terputus())
        self.assertEqual(r.hashes["glc:current_sentinel"]["v"], "tetap")
        self.assertNotIn("glc:current", r.hashes)


if __name__ == "__main__":
    unittest.main()
