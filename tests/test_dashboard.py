"""Uji dashboard UAS (T7 C70-C71, D1-D5 C72-C76, dan DOC04): kontrak hanya-baca dan AppTest v0 serta v5."""
import ast
import csv
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from dashboard import data

ROOT = Path(__file__).resolve().parents[1]
DIR_DASHBOARD = ROOT / "dashboard"

PERINTAH_TULIS_REDIS = frozenset({
    "set", "hset", "hmset", "mset", "setex", "psetex", "setnx",
    "zadd", "zrem", "zincrby", "delete", "unlink", "flushdb", "flushall",
    "hdel", "hincrby", "sadd", "srem", "lpush", "rpush", "expire", "pexpire", "rename",
})

try:
    from streamlit.testing.v1 import AppTest
    ADA_STREAMLIT = True
except ImportError:
    ADA_STREAMLIT = False


def periksa_hanya_baca(direktori: Path) -> list[str]:
    """Periksa semua berkas Python di direktori dashboard agar tidak ada panggilan tulis Redis (C71)."""
    temuan = []
    for berkas in sorted(direktori.rglob("*.py")):
        pohon = ast.parse(berkas.read_text(encoding="utf-8"), filename=str(berkas))
        for node in ast.walk(pohon):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                if node.func.attr in PERINTAH_TULIS_REDIS:
                    rel = berkas.relative_to(direktori)
                    temuan.append(f"{rel}:{node.lineno} memanggil .{node.func.attr}()")
    return temuan


class RedisBacaTiruan:
    """Tiruan ringan hanya baca untuk uji unit data.py dan AppTest tanpa server Redis."""
    def __init__(self, strings=None, hashes=None, zsets=None):
        self.strings = dict(strings or {})
        self.hashes = {k: dict(v) for k, v in (hashes or {}).items()}
        self.zsets = {k: list(v) for k, v in (zsets or {}).items()}

    def get(self, kunci):
        return self.strings.get(kunci)

    def hgetall(self, kunci):
        return dict(self.hashes.get(kunci, {}))

    def zrevrange(self, kunci, start, end, withscores=False):
        item = sorted(self.zsets.get(kunci, []), key=lambda x: (x[1], str(x[0])), reverse=True)
        potong = item[start:end + 1]
        return potong if withscores else [x[0] for x in potong]

    def scan_iter(self, match="*", count=100):
        import fnmatch
        semua = list(self.strings) + list(self.hashes) + list(self.zsets)
        for k in semua:
            if fnmatch.fnmatch(k, match):
                yield k

    def pipeline(self, transaction=False):
        return PipaBacaTiruan(self)


class PipaBacaTiruan:
    def __init__(self, induk: RedisBacaTiruan):
        self.induk = induk
        self.antrean = []

    def hgetall(self, kunci):
        self.antrean.append(kunci)

    def execute(self):
        hasil = [self.induk.hgetall(k) for k in self.antrean]
        self.antrean.clear()
        return hasil


def buat_redis_tiruan_contoh():
    return RedisBacaTiruan(
        strings={"glc:current": "0"},
        hashes={
            "glc:v0:kubus": {
                "2010|7|ID|landslide|rain": "355|1697|120|300",
                "2008|8|US|mudslide|downpour": "100|50|10|90",
            },
            "glc:v5:kubus": {
                "2010|7|ID|landslide|rain": "410|1750|130|310",
                "2008|8|US|mudslide|downpour": "120|60|12|95",
            },
            "glc:v0:country:ID": {"jumlah": "355", "korban": "1697", "pemicu:rain": "200"},
            "glc:v0:country:US": {"jumlah": "2992", "korban": "500", "pemicu:downpour": "1500"},
            "glc:v5:country:ID": {"jumlah": "410", "korban": "1815", "pemicu:rain": "220"},
            "glc:v5:country:US": {"jumlah": "3605", "korban": "510", "pemicu:downpour": "1600"},
            "glc:v0:ev:4924": {"tanggal": "2013-06-16 00:00:00", "tahun": "2013", "kode": "IN", "korban": "5000", "judul": "Kedarnath"},
            "glc:v5:ev:4924": {"tanggal": "2013-06-16 00:00:00", "tahun": "2013", "kode": "IN", "korban": "5001", "judul": "Kedarnath"},
            "glc:v0:sumber:tahun": {"2007": "230", "2010": "605", "2017": "700"},
            "glc:v5:sumber:tahun": {"2007": "230", "2010": "605", "2017": "700"},
            "glc:v0:akurasi": {"ID|5km": "140", "US|exact": "800"},
            "glc:v5:akurasi": {"ID|5km": "140", "US|exact": "850"},
            "glc:selisih:v0:v5": {
                "baris_berubah": "3056",
                "negara_kosong_v0": "1562",
                "negara_kosong_v5": "54",
                "test_v0": "90",
                "test_v5": "0",
                "exact_v0": "1386",
                "exact_v5": "1484",
                "korban_v0": "31061",
                "korban_v5": "31551",
                "pemicu_unknown_v0": "1691",
                "pemicu_unknown_v5": "2482",
            },
        },
        zsets={
            "glc:v0:top:fatal": [("4924", 5000.0)],
            "glc:v0:top:fatal:IN": [("4924", 5000.0)],
            "glc:v0:recent:IN": [("4924", 1371340800.0)],
            "glc:v5:top:fatal": [("4924", 5001.0)],
            "glc:v5:top:fatal:IN": [("4924", 5001.0)],
            "glc:v5:recent:IN": [("4924", 1371340800.0)],
        },
    )


def _peta_metric(at) -> dict[str, str]:
    return {m.label: m.value for m in at.metric}


def _koneksi_redis_nyata(test_case: unittest.TestCase):
    r = data.koneksi()
    try:
        r.ping()
    except Exception as e:
        test_case.skipTest(f"Redis tidak dapat dijangkau: {e}")
    return r


def _buka_halaman(halaman: str, versi_label: str = "v0", timeout: int = 20):
    at = AppTest.from_file(str(DIR_DASHBOARD / "app.py"), default_timeout=timeout).run()
    if at.sidebar.selectbox[0].value != versi_label:
        at.sidebar.selectbox[0].select(versi_label).run()
    if halaman != "Ringkasan":
        at.sidebar.radio[0].set_value(halaman).run()
    return at


class UjiDashboardKontrak(unittest.TestCase):
    def test_k2_hanya_baca_tanpa_perintah_tulis_redis(self):
        temuan = periksa_hanya_baca(DIR_DASHBOARD)
        self.assertEqual(temuan, [], f"Perintah tulis Redis terlarang ditemukan: {temuan}")

    def test_k2_uji_gagal_perintah_tulis_terdeteksi(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "data.py"
            p.write_text('def buruk(r):\n    r.set("x", 1)\n', encoding="utf-8")
            temuan = periksa_hanya_baca(Path(tmp))
            self.assertEqual(len(temuan), 1)
            self.assertIn(".set()", temuan[0])

    def test_k3_bawaan_database_1_dan_tolak_db_0(self):
        with patch.dict(os.environ, {}, clear=True):
            host, port, db = data.konfigurasi_redis()
            self.assertEqual((host, port, db), ("redis", 6379, 1))
        with patch.dict(os.environ, {"REDIS_DB": "0"}, clear=True), self.assertRaises(ValueError):
            data.konfigurasi_redis()
        with patch.dict(os.environ, {"REDIS_DB": "2"}, clear=True):
            self.assertEqual(data.konfigurasi_redis()[2], 2)

    def test_k4_pilihan_versi_dan_fungsi_baca_data(self):
        r = buat_redis_tiruan_contoh()
        self.assertEqual(data.daftar_versi(r=r), [0, 5])
        self.assertEqual(data.versi_aktif(r=r), 0)
        self.assertEqual(data.negara(0, "ID", r=r)["jumlah"], 355)
        self.assertEqual(data.kejadian(0, 4924, r=r)["korban"], "5000")
        self.assertEqual(data.top(0, n=1, r=r)[0]["event_id"], 4924)
        self.assertEqual(data.terbaru(0, "IN", n=1, r=r)[0]["event_id"], 4924)
        self.assertEqual(data.selisih(r=r)["negara_kosong_v5"], 54)


@unittest.skipUnless(ADA_STREAMLIT, "Membutuhkan streamlit (dijalankan di container dashboard)")
class UjiDashboardAppTest(unittest.TestCase):
    def test_k1_dan_k4_lima_halaman_tanpa_pengecualian_dengan_tiruan(self):
        r = buat_redis_tiruan_contoh()
        halaman_list = ["Ringkasan", "Negara", "Pola dan keterkaitan", "Pelaporan", "Versi data"]
        with patch.object(data, "koneksi", return_value=r):
            at = AppTest.from_file(str(DIR_DASHBOARD / "app.py"), default_timeout=15).run()
            self.assertEqual(len(at.exception), 0, f"Pengecualian awal: {at.exception}")
            pilih_versi = at.sidebar.selectbox[0]
            self.assertEqual(pilih_versi.options, ["v0", "v5"])
            self.assertEqual(pilih_versi.value, "v0")

            for nama in halaman_list:
                at.sidebar.radio[0].set_value(nama).run()
                self.assertEqual(len(at.exception), 0, f"Pengecualian pada halaman {nama}: {at.exception}")
                self.assertTrue(any(h.value == nama for h in at.header), f"Header {nama} tidak tampil")

    def test_k1_dan_k4_lima_halaman_dengan_redis_nyata_v0_dan_v5(self):
        r = _koneksi_redis_nyata(self)
        daftar = data.daftar_versi(r=r)
        self.assertIn(0, daftar, f"Versi 0 harus ada di Redis: {daftar}")
        self.assertIn(5, daftar, f"Versi 5 harus ada di Redis: {daftar}")

        at = AppTest.from_file(str(DIR_DASHBOARD / "app.py"), default_timeout=20).run()
        self.assertEqual(len(at.exception), 0, f"Pengecualian Redis nyata: {at.exception}")
        self.assertEqual(at.sidebar.selectbox[0].options, [f"v{v}" for v in daftar])
        for versi_lbl in ("v0", "v5"):
            at.sidebar.selectbox[0].select(versi_lbl).run()
            for nama in ("Ringkasan", "Negara", "Pola dan keterkaitan", "Pelaporan", "Versi data"):
                at.sidebar.radio[0].set_value(nama).run()
                self.assertEqual(len(at.exception), 0, f"Pengecualian Redis nyata {versi_lbl} pada {nama}: {at.exception}")

    def test_doc04_label_versi_salah_ditolak_di_semua_halaman_berversi(self):
        import pandas as pd
        from dashboard.halaman import negara, pelaporan, pola, ringkasan

        df_kubus_v0 = pd.DataFrame([{"tahun": 2010, "bulan": 7, "kode": "ID", "kategori": "landslide", "pemicu": "rain", "jumlah": 1, "korban": 1, "berkorban": 1, "terisi": 1}])
        df_kubus_v0.attrs["versi"] = 0
        df_neg_v0 = pd.DataFrame([{"kode": "ID", "jumlah": 355, "korban": 1697}])
        df_neg_v0.attrs["versi"] = 0

        with patch.object(data, "kubus", return_value=df_kubus_v0):
            with self.assertRaises(ValueError):
                ringkasan.render(5, None)
            with self.assertRaises(ValueError):
                pola.render(5, None)
            with self.assertRaises(ValueError):
                pelaporan.render(5, None)
        with patch.object(data, "semua_negara", return_value=df_neg_v0):
            with self.assertRaises(ValueError):
                negara.render(5, None)


@unittest.skipUnless(ADA_STREAMLIT, "Membutuhkan streamlit (dijalankan di container dashboard)")
class UjiDashboardD1(unittest.TestCase):
    """Uji kriteria D1 (C72) dan DOC04 pada halaman Ringkasan."""

    def test_d1_k1_v0_dan_v5_tanpa_filter_angka_utama_dan_cakupan(self):
        _koneksi_redis_nyata(self)
        at = _buka_halaman("Ringkasan", "v0")
        self.assertEqual(len(at.exception), 0, f"Pengecualian D1 K1: {at.exception}")

        metrik = _peta_metric(at)
        self.assertEqual(metrik.get("Total kejadian"), "11.033")
        self.assertEqual(metrik.get("Total korban"), "31.061")
        self.assertEqual(metrik.get("Korban terisi"), "9.648")
        self.assertEqual(metrik.get("Korban kosong"), "1.385")

        semua_caption = " ".join(c.value for c in at.caption).lower()
        self.assertIn("v0", semua_caption)
        self.assertIn("baris asli", semua_caption)
        self.assertIn("batch", semua_caption)
        self.assertIn("bukan pemantauan kejadian langsung", semua_caption)
        self.assertIn("2.442", semua_caption)
        self.assertIn("7.206", semua_caption)

        # v5 cocok dengan results/analitik/a1.csv dan b3.csv.
        at.sidebar.selectbox[0].select("v5").run()
        self.assertEqual(len(at.exception), 0)
        metrik_v5 = _peta_metric(at)
        self.assertEqual(metrik_v5.get("Total kejadian"), "11.033")
        self.assertEqual(metrik_v5.get("Total korban"), "31.551")
        self.assertEqual(metrik_v5.get("Korban terisi"), "9.710")

    def test_d1_k2_filter_tahun_2010(self):
        _koneksi_redis_nyata(self)
        at = _buka_halaman("Ringkasan", "v0")
        at.multiselect(key="d1_tahun").select(2010).run()
        self.assertEqual(len(at.exception), 0)
        self.assertEqual(_peta_metric(at).get("Total kejadian"), "1.536")
        self.assertIn("Tahun: 2010", " ".join(c.value for c in at.caption))

    def test_d1_k3_cari_event_id_4924_v0_v5_dan_kosong_dibedakan_dari_nol(self):
        _koneksi_redis_nyata(self)
        at = _buka_halaman("Ringkasan", "v0")
        at.text_input(key="d1_event_id").input("4924").run()
        self.assertEqual(len(at.exception), 0)
        metrik = _peta_metric(at)
        self.assertEqual(metrik.get("Event ID"), "4924")
        self.assertEqual(metrik.get("Korban kejadian"), "5000")
        self.assertIn("IN", metrik.get("Negara", ""))

        # DOC04: event_id 2 memiliki korban null di katalog, harus tampil kosong bukan 0.
        at.text_input(key="d1_event_id").set_value("2").run()
        self.assertEqual(len(at.exception), 0)
        self.assertEqual(_peta_metric(at).get("Korban kejadian"), "Kosong (tidak tercatat)")

        # Pada v5, event_id 4924 naik +1 oleh R4 menjadi 5001.
        at.sidebar.selectbox[0].select("v5").run()
        at.text_input(key="d1_event_id").set_value("4924").run()
        self.assertEqual(len(at.exception), 0)
        self.assertEqual(_peta_metric(at).get("Korban kejadian"), "5001")

    def test_d1_doc04_hasil_filter_kosong_dan_korban_semua_kosong(self):
        r = buat_redis_tiruan_contoh()
        with patch.object(data, "koneksi", return_value=r):
            at = AppTest.from_file(str(DIR_DASHBOARD / "app.py"), default_timeout=15).run()
            at.multiselect(key="d1_tahun").select(2010).run()
            at.multiselect(key="d1_pemicu").select("downpour").run()
            self.assertEqual(len(at.exception), 0)
            self.assertNotIn("Total kejadian", _peta_metric(at))
            self.assertIn("hasil kosong", " ".join(w.value for w in at.warning).lower())

        r_kosong = RedisBacaTiruan(
            strings={"glc:current": "0"},
            hashes={
                "glc:v0:kubus": {"2010|7|ID|landslide|rain": "5|0|0|0"},
                "glc:v0:sumber:tahun": {"2010": "605"},
            },
        )
        with patch.object(data, "koneksi", return_value=r_kosong):
            at2 = AppTest.from_file(str(DIR_DASHBOARD / "app.py"), default_timeout=15).run()
            metrik = _peta_metric(at2)
            self.assertEqual(metrik.get("Total kejadian"), "5")
            self.assertEqual(metrik.get("Total korban"), "Kosong")
            self.assertEqual(metrik.get("Korban terisi"), "0")
            self.assertEqual(metrik.get("Korban kosong"), "5")

    def test_d1_cocok_dengan_agregat_a1_dan_a5_v0(self):
        from dashboard.halaman import ringkasan

        r = _koneksi_redis_nyata(self)
        df_kubus = data.kubus(0, r=r)
        df_tahun = ringkasan.ringkas_per_tahun(df_kubus, data.sumber(0, r=r))
        df_pemicu = ringkasan.ringkas_per_kolom(df_kubus, "pemicu")

        a1_per_tahun: dict[int, int] = {}
        with (ROOT / "results" / "analitik" / "a1.csv").open(encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                if row["versi"] == "v0":
                    t = int(row["tahun"])
                    a1_per_tahun[t] = a1_per_tahun.get(t, 0) + int(row["jumlah"])
        self.assertEqual(dict(zip(df_tahun["tahun"], df_tahun["jumlah"])), a1_per_tahun)

        a5_per_pemicu: dict[str, int] = {}
        with (ROOT / "results" / "analitik" / "a5.csv").open(encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                if row["versi"] == "v0":
                    p = row["pemicu"]
                    a5_per_pemicu[p] = a5_per_pemicu.get(p, 0) + int(row["jumlah"])
        self.assertEqual(dict(zip(df_pemicu["pemicu"], df_pemicu["jumlah"])), a5_per_pemicu)


@unittest.skipUnless(ADA_STREAMLIT, "Membutuhkan streamlit (dijalankan di container dashboard)")
class UjiDashboardD2(unittest.TestCase):
    """Uji kriteria D2 (C73) dan DOC04 pada halaman Negara."""

    def test_d2_k1_k2_k3_v0(self):
        _koneksi_redis_nyata(self)
        at = _buka_halaman("Negara", "v0")
        self.assertEqual(len(at.exception), 0, f"Pengecualian D2 v0: {at.exception}")

        # K1: Negara ID, v0 -> jumlah 355, korban 1.697 (bawaan selectbox adalah ID).
        metrik = _peta_metric(at)
        self.assertEqual(metrik.get("Jumlah kejadian negara"), "355")
        self.assertEqual(metrik.get("Total korban negara"), "1.697")

        # K2: 15 negara teratas v0 -> US (2992), IN (1265), XX ditampilkan sebagai Tanpa negara di luar peringkat.
        df_top15 = at.dataframe[0].value
        self.assertEqual(len(df_top15), 15)
        self.assertNotIn("XX", set(df_top15["kode"]))
        self.assertEqual((df_top15.iloc[0]["kode"], int(df_top15.iloc[0]["jumlah"])), ("US", 2992))
        self.assertEqual((df_top15.iloc[1]["kode"], int(df_top15.iloc[1]["jumlah"])), ("IN", 1265))
        semua_caption = " ".join(c.value for c in at.caption)
        self.assertIn("Tanpa negara", semua_caption)
        self.assertIn("1.562", semua_caption)
        self.assertIn("baris asli", semua_caption.lower())
        self.assertIn("bukan pemantauan kejadian langsung", semua_caption.lower())

        # K3: 10 kejadian paling mematikan global v0.
        # Urutan dataframe: [0]=top15, [1]=pemicu ID, [2]=20 terbaru ID, [3]=top10 global, [4]=top10 ID.
        df_top10_global = at.dataframe[3].value
        urutan_v0 = [int(x) for x in df_top10_global["event_id"]]
        self.assertEqual(urutan_v0, [4924, 6009, 2218, 1078, 4652, 2989, 1538, 2990, 10790, 10029])

    def test_d2_v5_cocok_dengan_a3_dan_a4(self):
        _koneksi_redis_nyata(self)
        at = _buka_halaman("Negara", "v5")
        self.assertEqual(len(at.exception), 0, f"Pengecualian D2 v5: {at.exception}")

        metrik = _peta_metric(at)
        self.assertEqual(metrik.get("Jumlah kejadian negara"), "410")
        self.assertEqual(metrik.get("Total korban negara"), "1.815")

        df_top15 = at.dataframe[0].value
        self.assertNotIn("XX", set(df_top15["kode"]))
        self.assertEqual((df_top15.iloc[0]["kode"], int(df_top15.iloc[0]["jumlah"])), ("US", 3605))
        self.assertEqual((df_top15.iloc[1]["kode"], int(df_top15.iloc[1]["jumlah"])), ("IN", 1500))
        self.assertIn("54", " ".join(c.value for c in at.caption))

        # Cocokkan top10 global dan top10 ID terhadap results/analitik/a4.csv v5.
        a4_g, a4_id = [], []
        with (ROOT / "results" / "analitik" / "a4.csv").open(encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                if row["versi"] == "v5":
                    if row["lingkup"] == "global":
                        a4_g.append((int(row["peringkat"]), int(row["event_id"]), int(row["korban"])))
                    elif row["lingkup"] == "ID":
                        a4_id.append((int(row["peringkat"]), int(row["event_id"]), int(row["korban"])))
        a4_g.sort()
        a4_id.sort()

        df_top10_g = at.dataframe[3].value
        df_top10_id = at.dataframe[4].value
        self.assertEqual(
            [(int(r["event_id"]), int(r["korban"])) for _, r in df_top10_g.iterrows()],
            [(eid, k) for _, eid, k in a4_g],
        )
        self.assertEqual(
            [(int(r["event_id"]), int(r["korban"])) for _, r in df_top10_id.iterrows()],
            [(eid, k) for _, eid, k in a4_id],
        )


@unittest.skipUnless(ADA_STREAMLIT, "Membutuhkan streamlit (dijalankan di container dashboard)")
class UjiDashboardD3(unittest.TestCase):
    """Uji kriteria D3 (C74) dan DOC04 pada halaman Pola dan keterkaitan."""

    def test_d3_k1_k2_k3_v0_dan_v5(self):
        _koneksi_redis_nyata(self)
        for versi_lbl, target_terisi, target_berkorban in (("v0", "9.648", "2.442"), ("v5", "9.710", None)):
            at = _buka_halaman("Pola dan keterkaitan", versi_lbl)
            self.assertEqual(len(at.exception), 0, f"Pengecualian D3 {versi_lbl}: {at.exception}")

            metrik = _peta_metric(at)
            # K1: bulan terbanyak Juli, 1.294 kejadian.
            self.assertEqual(metrik.get("Bulan terbanyak"), "Juli")
            self.assertEqual(metrik.get("Kejadian bulan terbanyak"), "1.294")
            # K2: B1 penyebut korban terisi.
            self.assertEqual(metrik.get("Baris korban terisi"), target_terisi)
            if target_berkorban is not None:
                self.assertEqual(metrik.get("Korban lebih dari 0"), target_berkorban)
                self.assertEqual(metrik.get("Korban bernilai 0"), "7.206")
                self.assertEqual(metrik.get("Korban kosong"), "1.385")

            # K3: B4 jumlah baris per kode dan proporsi sama dengan results/analitik/b4.csv.
            # Urutan dataframe: [0]=bulanan A2, [1]=B1, [2]=B4.
            df_b4 = at.dataframe[2].value
            b4_csv = {}
            with (ROOT / "results" / "analitik" / "b4.csv").open(encoding="utf-8", newline="") as f:
                for row in csv.DictReader(f):
                    if row["versi"] == versi_lbl:
                        b4_csv[row["kode"]] = (
                            int(row["jumlah"]),
                            float(row["proporsi_exact"]),
                            float(row["proporsi_25km_lebih"]),
                        )
            self.assertEqual(len(df_b4), len(b4_csv))
            for _, row in df_b4.iterrows():
                jml, pe, p25 = b4_csv[row["kode"]]
                self.assertEqual(int(row["jumlah"]), jml)
                self.assertAlmostEqual(float(row["proporsi_exact"]), pe, places=6)
                self.assertAlmostEqual(float(row["proporsi_25km_lebih"]), p25, places=6)

            semua_caption = " ".join(c.value for c in at.caption).lower()
            self.assertIn("tidak mengklaim sebab-akibat", semua_caption)
            self.assertIn("baris asli", semua_caption)


@unittest.skipUnless(ADA_STREAMLIT, "Membutuhkan streamlit (dijalankan di container dashboard)")
class UjiDashboardD4(unittest.TestCase):
    """Uji kriteria D4 (C75) dan DOC04 pada halaman Pelaporan."""

    def test_d4_k1_k2_v0_dan_v5(self):
        _koneksi_redis_nyata(self)
        for versi_lbl in ("v0", "v5"):
            at = _buka_halaman("Pelaporan", versi_lbl)
            self.assertEqual(len(at.exception), 0, f"Pengecualian D4 {versi_lbl}: {at.exception}")

            metrik = _peta_metric(at)
            # K1: sumber 2007: 230, 2010: 605, 2017: 700.
            self.assertEqual(metrik.get("Sumber 2007"), "230")
            self.assertEqual(metrik.get("Sumber 2010"), "605")
            self.assertEqual(metrik.get("Sumber 2017"), "700")
            # K2: rentang bawaan 2007..2017 -> 10.988 kejadian.
            self.assertEqual(metrik.get("Total kejadian rentang"), "10.988")

            df_pel = at.dataframe[0].value
            b2_csv = {}
            with (ROOT / "results" / "analitik" / "b2.csv").open(encoding="utf-8", newline="") as f:
                for row in csv.DictReader(f):
                    if row["versi"] == versi_lbl:
                        b2_csv[int(row["tahun"])] = (int(row["jumlah"]), int(row["sumber"]))
            aktual = {int(r["tahun"]): (int(r["jumlah"]), int(r["sumber"])) for _, r in df_pel.iterrows()}
            self.assertEqual(aktual, b2_csv)

    def test_d4_doc04_tahun_tanpa_sumber_tampil_kosong_bukan_nol(self):
        _koneksi_redis_nyata(self)
        at = _buka_halaman("Pelaporan", "v0")
        at.slider(key="d4_rentang_tahun").set_range(1988, 2006).run()
        self.assertEqual(len(at.exception), 0)
        metrik = _peta_metric(at)
        self.assertEqual(metrik.get("Sumber 2007"), "Kosong")
        df_pel = at.dataframe[0].value
        self.assertTrue(df_pel["sumber"].isna().all())


@unittest.skipUnless(ADA_STREAMLIT, "Membutuhkan streamlit (dijalankan di container dashboard)")
class UjiDashboardD5(unittest.TestCase):
    """Uji kriteria D5 (C76) dan DOC04 pada halaman Versi data."""

    def test_d5_k1_k2_k3_dan_batas_inferensi_simulasi(self):
        _koneksi_redis_nyata(self)
        at = _buka_halaman("Versi data", "v5")
        self.assertEqual(len(at.exception), 0, f"Pengecualian D5: {at.exception}")

        metrik = _peta_metric(at)
        # K1: negara kosong v0 1.562 -> v5 54.
        self.assertEqual(metrik.get("Negara kosong (v0 -> v5)"), "1.562 -> 54")
        # K2: test v0 90 -> v5 0.
        self.assertEqual(metrik.get("Penanda test (v0 -> v5)"), "90 -> 0")
        # K3: selisih korban sama dengan b3.csv baris korban.
        b3_csv = {}
        with (ROOT / "results" / "analitik" / "b3.csv").open(encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                b3_csv[row["ukuran"]] = (int(row["nilai_v0"]), int(row["nilai_v5"]), int(row["selisih"]))

        k_v0, k_v5, k_sel = b3_csv["korban"]
        self.assertEqual(metrik.get("Total korban (v0 -> v5)"), f"{k_v0:,}".replace(",", ".") + " -> " + f"{k_v5:,}".replace(",", "."))

        df_b3 = at.dataframe[0].value
        aktual_b3 = {r["ukuran"]: (int(r["nilai_v0"]), int(r["nilai_v5"]), int(r["selisih"])) for _, r in df_b3.iterrows()}
        self.assertEqual(aktual_b3, b3_csv)
        self.assertEqual(aktual_b3["korban"][2], k_sel)

        # DOC04: batas inferensi R1 dan simulasi R3 sampai R5 terlihat.
        semua_teks = (" ".join(i.value for i in at.info) + " " + " ".join(c.value for c in at.caption)).lower()
        self.assertIn("100 km", semua_teks)
        self.assertIn("simulasi", semua_teks)
        self.assertIn("bukan a/b testing", semua_teks)
        self.assertIn("baris asli", semua_teks)

        # Pilihan ukuran pembanding negara, pemicu, korban berjalan tanpa pengecualian.
        for opsi in ("negara", "pemicu", "korban"):
            at.selectbox(key="d5_ukuran").select(opsi).run()
            self.assertEqual(len(at.exception), 0, f"Pengecualian D5 opsi {opsi}: {at.exception}")
            self.assertGreater(len(at.dataframe[1].value), 0)


if __name__ == "__main__":
    unittest.main()
