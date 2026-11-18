import contextlib
import csv
import io
import os
import random
import sys
import tempfile
import unittest
from pathlib import Path

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from scripts.data import generate as gen_mod  # noqa: E402
from scripts.data import periksa_skenario as check_mod  # noqa: E402


class _FixedDeltaRng:
    def __init__(self, delta: float):
        self.delta = delta

    def uniform(self, _a: float, _b: float) -> float:
        return self.delta


def _make_clean_row(
    event_id: str,
    event_date: str,
    tahun: str,
    bulan: str,
    lat: str,
    lon: str,
    fatality: str = "5",
    description: str = "Normal desc",
    country_code: str = "ID",
    category: str = "landslide",
) -> list[str]:
    values = {
        "event_id": event_id,
        "event_date": event_date,
        "tahun": tahun,
        "bulan": bulan,
        "event_title": f"Event {event_id}",
        "event_description": description,
        "landslide_category": category,
        "landslide_trigger": "rain",
        "landslide_size": "medium",
        "landslide_setting": "natural_slope",
        "fatality_count": fatality,
        "injury_count": "",
        "country_name": "Indonesia" if country_code == "ID" else "",
        "country_code": country_code,
        "admin_division_name": "",
        "location_accuracy": "5km",
        "latitude": lat,
        "longitude": lon,
        "storm_name": "",
        "source_name": "Media",
        "event_import_source": "glc",
        "is_synthetic": "false",
        "source_event_id": event_id,
    }
    return [values[col] for col in gen_mod.KOLOM_BERSIH]


class TestGenerateAndVerify(unittest.TestCase):
    def _write_clean_csv(self, path: Path, rows: list[list[str]]) -> None:
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(gen_mod.KOLOM_BERSIH)
            writer.writerows(rows)

    def test_shift_coordinate_bounds_and_wrapping(self):
        wrapped_pos = float(gen_mod.shift_coordinate("179.80000", 0.5, _FixedDeltaRng(0.4), "lon"))
        self.assertAlmostEqual(wrapped_pos, -179.8, places=5)
        self.assertTrue(-180.0 <= wrapped_pos <= 180.0)

        wrapped_neg = float(gen_mod.shift_coordinate("-179.90000", 0.5, _FixedDeltaRng(-0.3), "lon"))
        self.assertAlmostEqual(wrapped_neg, 179.8, places=5)
        self.assertTrue(-180.0 <= wrapped_neg <= 180.0)

        clamped_pos = float(gen_mod.shift_coordinate("89.90000", 0.5, _FixedDeltaRng(0.4), "lat"))
        self.assertEqual(clamped_pos, 90.0)

        clamped_neg = float(gen_mod.shift_coordinate("-89.90000", 0.5, _FixedDeltaRng(-0.4), "lat"))
        self.assertEqual(clamped_neg, -90.0)

    def test_shift_timestamp_preserves_year_time_and_updates_month(self):
        rng = random.Random(42)
        for source_ts, expected_year, expected_time in (
            ("2008-08-01 00:00:00", "2008", "00:00:00"),
            ("2015-12-31 23:45:00", "2015", "23:45:00"),
        ):
            for _ in range(10):
                new_ts, new_month = gen_mod.shift_timestamp(source_ts, rng)
                match = check_mod.TIMESTAMP_FULL_RE.match(new_ts)
                self.assertIsNotNone(match)
                year, month, day, time_part = match.groups()
                self.assertEqual(year, expected_year)
                self.assertEqual(time_part, expected_time)
                self.assertTrue(1 <= int(month) <= 12)
                self.assertTrue(1 <= int(day) <= 28)
                self.assertEqual(new_month, str(int(month)))

    def test_generate_and_verify_mini_scenario_and_determinism(self):
        base_rows = [
            _make_clean_row("10", "2008-08-01 00:00:00", "2008", "8", "89.90000", "179.80000", "5", "Line 1\nLine 2"),
            _make_clean_row("25", "2010-07-15 14:20:00", "2010", "7", "-89.90000", "-179.80000", "", "Empty fat", ""),
            _make_clean_row("300", "2017-01-05 09:05:00", "2017", "1", "-7.50000", "110.20000", "10", "Normal", "US", "mudslide"),
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            s1_path = tmp / "s1.csv"
            out_a = tmp / "run_a.csv"
            out_b = tmp / "run_b.csv"
            self._write_clean_csv(s1_path, base_rows)

            info_a = gen_mod.generate_dataset(s1_path, out_a, factor=3, seed=42)
            info_b = gen_mod.generate_dataset(s1_path, out_b, factor=3, seed=42)
            self.assertEqual(info_a["sha256"], info_b["sha256"])
            self.assertEqual(info_a["total_baris"], 9)
            self.assertEqual(info_a["total_korban"], 45)

            s1_bytes = s1_path.read_bytes()
            self.assertEqual(out_a.read_bytes()[: len(s1_bytes)], s1_bytes)

            checks, _ = check_mod.verify_scenario("s2", s1_path, out_a, factor=3)
            for name, passed, detail in checks:
                self.assertTrue(passed, f"{name} gagal: {detail}")

    def test_verify_scenario_rejects_legacy_1000_formula_and_stale_month(self):
        base_rows = [
            _make_clean_row("1", "2008-08-01 00:00:00", "2008", "8", "-7.50000", "110.20000", "2"),
            _make_clean_row("1001", "2010-07-15 14:20:00", "2010", "7", "-7.60000", "110.30000", "3"),
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            s1_path = tmp / "s1.csv"
            bad_legacy = tmp / "bad_legacy.csv"
            self._write_clean_csv(s1_path, base_rows)

            gen_mod.generate_dataset(s1_path, bad_legacy, factor=3, seed=42, use_legacy_formula=True)
            legacy_checks, _ = check_mod.verify_scenario("s2", s1_path, bad_legacy, factor=3)
            check_map = {name: passed for name, passed, _ in legacy_checks}
            self.assertFalse(check_map["event_id unik tanpa duplikat"])
            self.assertFalse(check_map["Rumus salinan event_id (basis 1,000,000)"])

            good_path = tmp / "good.csv"
            gen_mod.generate_dataset(s1_path, good_path, factor=3, seed=42)
            with good_path.open("r", encoding="utf-8", newline="") as f_in:
                all_rows = list(csv.reader(f_in))
            bulan_idx = all_rows[0].index("bulan")
            all_rows[-1][bulan_idx] = "99"
            stale_path = tmp / "stale_month.csv"
            self._write_clean_csv(stale_path, all_rows[1:])

            stale_checks, _ = check_mod.verify_scenario("s2", s1_path, stale_path, factor=3)
            stale_map = {name: passed for name, passed, _ in stale_checks}
            self.assertFalse(stale_map["Tanggal salinan dalam tahun/jam sama, hari 1-28, dan bulan terbarui"])

    def test_log_path_inside_results_rejected(self):
        stderr_buf = io.StringIO()
        with contextlib.redirect_stderr(stderr_buf):
            code = check_mod.main(["--skenario", "s2", "--log", "results/forbidden.log"])
        self.assertEqual(code, 2)
        self.assertIn("results/", stderr_buf.getvalue())


if __name__ == "__main__":
    unittest.main()
