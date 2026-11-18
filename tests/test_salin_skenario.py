import contextlib
import hashlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from scripts import salin_skenario_ke_hdfs as copy_mod  # noqa: E402


class TestSalinSkenarioKeHdfs(unittest.TestCase):
    def _create_temp_scenarios(self, tmp_dir: Path) -> dict[str, tuple[int, str]]:
        expected = {}
        for idx, scenario in enumerate(copy_mod.SCENARIOS, start=1):
            content = f"event_id,val\n{idx},data-{scenario}\n".encode("utf-8")
            file_path = tmp_dir / f"{scenario}.csv"
            file_path.write_bytes(content)
            expected[scenario] = (len(content), hashlib.sha256(content).hexdigest())
        return expected

    def _build_mock_runner(
        self,
        expected: dict[str, tuple[int, str]],
        recorded_cmds: list[list[str]],
        override_sha: dict[str, str] | None = None,
        override_size: dict[str, int] | None = None,
        missing_hdfs: set[str] | None = None,
    ):
        override_sha = override_sha or {}
        override_size = override_size or {}
        missing_hdfs = missing_hdfs or set()

        def runner(cmd: list[str]) -> subprocess.CompletedProcess:
            recorded_cmds.append(cmd)
            joined = " ".join(cmd)
            scenario = next((s for s in copy_mod.SCENARIOS if f"/{s}/csv/data.csv" in joined), None)
            if "-stat" in cmd and scenario is not None:
                if scenario in missing_hdfs:
                    return subprocess.CompletedProcess(cmd, 1, "", "ls: No such file or directory")
                size = override_size.get(scenario, expected[scenario][0])
                return subprocess.CompletedProcess(cmd, 0, f"{size}\n", "")
            if "sha256sum" in joined and scenario is not None:
                sha = override_sha.get(scenario, expected[scenario][1])
                return subprocess.CompletedProcess(cmd, 0, f"{sha}  -\n", "")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        return runner

    def test_copy_and_verify_single_and_all_scenarios_pass(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            expected = self._create_temp_scenarios(tmp)
            cmds: list[list[str]] = []
            runner = self._build_mock_runner(expected, cmds)

            stdout_buf = io.StringIO()
            with contextlib.redirect_stdout(stdout_buf):
                code = copy_mod.main(["--skenario", "semua"], runner=runner, local_dir=tmp)

            self.assertEqual(code, 0)
            output = stdout_buf.getvalue()
            self.assertIn("KESIMPULAN salin_skenario_ke_hdfs: LULUS", output)
            self.assertEqual(output.count("[ LULUS ]"), 12)

            put_cmds = [c for c in cmds if "-put" in c]
            self.assertEqual(len(put_cmds), 4)
            for put_cmd in put_cmds:
                self.assertIn("dfs.replication=1", put_cmd)
                self.assertIn("-f", put_cmd)

            cmds.clear()
            with contextlib.redirect_stdout(io.StringIO()):
                single_code = copy_mod.main(["--skenario", "s1"], runner=runner, local_dir=tmp)
            self.assertEqual(single_code, 0)
            self.assertEqual(len([c for c in cmds if "-put" in c]), 1)

    def test_verify_detects_sha256_mismatch_and_size_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            expected = self._create_temp_scenarios(tmp)
            bad_sha = ("0" if expected["s1"][1][0] != "0" else "1") + expected["s1"][1][1:]

            cmds: list[list[str]] = []
            runner = self._build_mock_runner(expected, cmds, override_sha={"s1": bad_sha})
            stdout_buf = io.StringIO()
            with contextlib.redirect_stdout(stdout_buf):
                code = copy_mod.main(["--skenario", "s1", "--hanya-periksa"], runner=runner, local_dir=tmp)
            self.assertEqual(code, 1)
            self.assertIn("[ LULUS ] Ukuran byte s1 sama dengan lokal", stdout_buf.getvalue())
            self.assertIn("[ GAGAL ] SHA-256 s1 sama dengan lokal", stdout_buf.getvalue())
            self.assertIn("KESIMPULAN salin_skenario_ke_hdfs: GAGAL", stdout_buf.getvalue())
            self.assertEqual([c for c in cmds if "-put" in c], [])

            size_runner = self._build_mock_runner(expected, [], override_size={"s1": expected["s1"][0] + 1})
            with contextlib.redirect_stdout(io.StringIO()):
                size_code = copy_mod.main(["--skenario", "s1", "--hanya-periksa"], runner=size_runner, local_dir=tmp)
            self.assertEqual(size_code, 1)

            missing_runner = self._build_mock_runner(expected, [], missing_hdfs={"s1"})
            with contextlib.redirect_stdout(io.StringIO()):
                missing_code = copy_mod.main(["--skenario", "s1", "--hanya-periksa"], runner=missing_runner, local_dir=tmp)
            self.assertEqual(missing_code, 1)

    def test_missing_local_file_fails_and_results_log_rejected(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            cmds: list[list[str]] = []
            runner = self._build_mock_runner({}, cmds)
            stdout_buf = io.StringIO()
            with contextlib.redirect_stdout(stdout_buf):
                code = copy_mod.main(["--skenario", "s1"], runner=runner, local_dir=tmp)
            self.assertEqual(code, 1)
            self.assertIn("[ GAGAL ] Berkas lokal s1 tersedia", stdout_buf.getvalue())
            self.assertEqual(cmds, [])

        stderr_buf = io.StringIO()
        with contextlib.redirect_stderr(stderr_buf):
            log_code = copy_mod.main(["--skenario", "s1", "--log", "results/forbidden.log"])
        self.assertEqual(log_code, 2)
        self.assertIn("results/", stderr_buf.getvalue())


if __name__ == "__main__":
    unittest.main()
