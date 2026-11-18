import contextlib
import csv
import glob
import importlib.util
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from common.kolom import KOLOM_ASLI  # noqa: E402
from scripts import bersihkan as bersihkan_cli  # noqa: E402

HAS_SPARK = importlib.util.find_spec("pyspark") is not None


def _build_raw_row(overrides: dict[str, str]) -> list[str]:
    defaults = {col: "" for col in KOLOM_ASLI}
    defaults.update({
        "source_name": "Media A",
        "event_id": "1",
        "event_date": "08/01/2008 12:00:00 AM",
        "event_title": "Event",
        "last_edited_date": "02/15/2018 03:51:00 PM",
        "longitude": "110.2",
        "latitude": "-7.5",
    })
    defaults.update(overrides)
    return [defaults[col] for col in KOLOM_ASLI]


class TestVerifyCleanS1(unittest.TestCase):
    def _write_csv(self, path: Path, header: list[str], rows: list[list[str]], lineterminator: str = "\n") -> None:
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator=lineterminator)
            writer.writerow(header)
            writer.writerows(rows)

    def test_verify_clean_s1_detects_missing_row_and_bad_header(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            raw_path = tmp / "raw.csv"
            clean_path = tmp / "clean.csv"
            self._write_csv(
                raw_path,
                KOLOM_ASLI,
                [_build_raw_row({"event_id": "684"}), _build_raw_row({"event_id": "955"})],
            )
            clean_row_684 = [
                "684", "2008-08-01 00:00:00", "2008", "8", "Event", "", "", "", "", "",
                "", "", "", "", "", "", "-7.5", "110.2", "", "Media A", "", "false", "684",
            ]
            self._write_csv(clean_path, list(bersihkan_cli.KOLOM_BERSIH), [clean_row_684])

            checks = dict((name, ok) for name, ok, _ in bersihkan_cli.verify_clean_s1(clean_path, raw_path))
            self.assertFalse(checks[f"Jumlah baris {bersihkan_cli.EXPECTED_RECORD_COUNT:,} dan format LF UTF-8"])
            self.assertFalse(checks["Himpunan event_id identik dan unik"])

            bad_header_path = tmp / "bad_header.csv"
            self._write_csv(bad_header_path, list(bersihkan_cli.KOLOM_BERSIH[:-1]), [clean_row_684[:-1]])
            bad_header_checks = dict(
                (name, ok) for name, ok, _ in bersihkan_cli.verify_clean_s1(bad_header_path, raw_path)
            )
            self.assertFalse(bad_header_checks["Header sama dengan KOLOM_BERSIH (23 kolom)"])

            crlf_path = tmp / "crlf.csv"
            self._write_csv(crlf_path, list(bersihkan_cli.KOLOM_BERSIH), [clean_row_684], lineterminator="\r\n")
            crlf_checks = dict((name, ok) for name, ok, _ in bersihkan_cli.verify_clean_s1(crlf_path, raw_path))
            self.assertFalse(crlf_checks[f"Jumlah baris {bersihkan_cli.EXPECTED_RECORD_COUNT:,} dan format LF UTF-8"])

    def test_log_path_inside_results_rejected(self):
        stderr_buf = io.StringIO()
        with contextlib.redirect_stderr(stderr_buf):
            code = bersihkan_cli.main(["--hanya-periksa", "--log", "results/forbidden.log"])
        self.assertEqual(code, 2)
        self.assertIn("results/", stderr_buf.getvalue())


@unittest.skipUnless(HAS_SPARK, "pyspark tidak terpasang")
class TestBersihkanSpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("test_bersihkan")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _make_raw_df(self, rows: list[list[str]]):
        from common.baca_csv import SKEMA_MENTAH

        return self.spark.createDataFrame([tuple(r) for r in rows], SKEMA_MENTAH)

    def test_bersihkan_types_utc_and_whitespace(self):
        from common.baca_csv import KOLOM_BERSIH, SKEMA_BERSIH, bersihkan

        raw_df = self._make_raw_df([
            _build_raw_row({
                "event_id": "684",
                "event_date": "08/01/2008 12:00:00 AM",
                "event_title": "  Title With Spaces  ",
                "event_description": "Line 1\nLine 2",
                "fatality_count": "",
                "injury_count": "",
                "country_code": "",
                "country_name": "",
                "latitude": "45.12345",
                "longitude": "-120.54321",
                "source_name": "Media A",
            }),
            _build_raw_row({
                "event_id": "955",
                "event_date": "02/15/2018 03:51:00 PM",
                "event_title": "Second",
                "event_description": "Desc\nMultiline",
                "fatality_count": "5",
                "injury_count": "2",
                "country_code": "ID",
                "country_name": "Indonesia",
                "latitude": "-7.5",
                "longitude": "110.2",
                "source_name": "Media B",
            }),
        ])

        clean_df = bersihkan(raw_df)
        self.assertEqual(clean_df.columns, KOLOM_BERSIH)
        self.assertEqual(
            [(f.name, f.dataType.simpleString()) for f in clean_df.schema.fields],
            [(f.name, f.dataType.simpleString()) for f in SKEMA_BERSIH.fields],
        )

        rows = {row["event_id"]: row for row in clean_df.collect()}
        r684 = rows[684]
        self.assertEqual(r684["event_date"].strftime("%Y-%m-%d %H:%M:%S"), "2008-08-01 00:00:00")
        self.assertEqual(r684["tahun"], 2008)
        self.assertEqual(r684["bulan"], 8)
        self.assertIsNone(r684["fatality_count"])
        self.assertIsNone(r684["injury_count"])
        self.assertIsNone(r684["country_code"])
        self.assertEqual(r684["event_title"], "  Title With Spaces  ")
        self.assertEqual(r684["event_description"], "Line 1\nLine 2")
        self.assertFalse(r684["is_synthetic"])
        self.assertEqual(r684["source_event_id"], 684)

        r955 = rows[955]
        self.assertEqual(r955["event_date"].strftime("%Y-%m-%d %H:%M:%S"), "2018-02-15 15:51:00")
        self.assertEqual(r955["tahun"], 2018)
        self.assertEqual(r955["bulan"], 2)
        self.assertEqual(r955["fatality_count"], 5)
        self.assertEqual(r955["injury_count"], 2)
        self.assertFalse(r955["is_synthetic"])
        self.assertEqual(r955["source_event_id"], 955)

    def test_bersihkan_rejects_conversion_loss(self):
        from common.baca_csv import bersihkan

        pm_df = self._make_raw_df([
            _build_raw_row({
                "event_id": "10",
                "event_date": "02/15/2018 03:51:00 PM",
            })
        ])
        with self.assertRaises(ValueError) as ctx:
            bersihkan(pm_df, pola_tanggal="MM/dd/yyyy HH:mm:ss")
        self.assertIn("event_date", str(ctx.exception))

        bad_int_df = self._make_raw_df([
            _build_raw_row({
                "event_id": "11",
                "event_date": "02/15/2018 03:51:00 PM",
                "fatality_count": "not_an_int",
            })
        ])
        with self.assertRaises(ValueError) as int_ctx:
            bersihkan(bad_int_df)
        self.assertIn("fatality_count", str(int_ctx.exception))

    def test_tulis_dan_baca_csv_bersih_roundtrip(self):
        from common.baca_csv import KOLOM_BERSIH, baca_csv_bersih, bersihkan, tulis_csv_bersih

        raw_df = self._make_raw_df([
            _build_raw_row({
                "event_id": "684",
                "event_date": "08/01/2008 12:00:00 AM",
                "event_title": "  Spaced  ",
                "event_description": "Line A\nLine B",
                "fatality_count": "",
            })
        ])
        clean_df = bersihkan(raw_df)

        with tempfile.TemporaryDirectory() as tmp_dir:
            out_folder = os.path.join(tmp_dir, "clean_out")
            tulis_csv_bersih(clean_df, out_folder)
            part_files = glob.glob(os.path.join(out_folder, "part-*.csv"))
            self.assertEqual(len(part_files), 1)
            raw_bytes = Path(part_files[0]).read_bytes()
            self.assertNotIn(b"\r", raw_bytes)

            with open(part_files[0], encoding="utf-8", newline="") as handle:
                parsed = list(csv.reader(handle))
            self.assertEqual(parsed[0], KOLOM_BERSIH)
            self.assertEqual(len(parsed), 2)

            readback_df = baca_csv_bersih(self.spark, out_folder)
            row = readback_df.collect()[0]
            self.assertEqual(row["event_id"], 684)
            self.assertEqual(row["event_date"].strftime("%Y-%m-%d %H:%M:%S"), "2008-08-01 00:00:00")
            self.assertEqual(row["event_title"], "  Spaced  ")
            self.assertEqual(row["event_description"], "Line A\nLine B")
            self.assertIsNone(row["fatality_count"])

            dropped_df = clean_df.drop("bulan")
            missing_folder = os.path.join(tmp_dir, "missing_out")
            with self.assertRaises(ValueError):
                tulis_csv_bersih(dropped_df, missing_folder)
            self.assertFalse(os.path.exists(missing_folder))

            wrong_header_csv = Path(tmp_dir) / "wrong_header.csv"
            wrong_header_csv.write_text("event_id,wrong_col\n1,2\n", encoding="utf-8", newline="\n")
            with self.assertRaises(Exception):
                baca_csv_bersih(self.spark, str(wrong_header_csv)).collect()


if __name__ == "__main__":
    unittest.main()
