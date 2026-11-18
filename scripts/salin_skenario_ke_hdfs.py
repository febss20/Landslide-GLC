import argparse
import datetime
import hashlib
import io
import os
import subprocess
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import common.config as config_mod

SCENARIOS = ("s1", "s2", "s3", "s4")


def resolve_repo_path(raw_path: Path) -> Path:
    return raw_path if raw_path.is_absolute() else ROOT_DIR / raw_path


def is_inside_results(path: Path) -> bool:
    results_dir = getattr(config_mod, "RESULTS_DIR", ROOT_DIR / "results")
    results_root = Path(results_dir).resolve()
    resolved_target = path.resolve()
    return resolved_target == results_root or results_root in resolved_target.parents


def get_uas_root() -> str:
    return os.getenv("UAS_ROOT", getattr(config_mod, "UAS_ROOT", "/glc/uas")).rstrip("/")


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
        f"# Kartu T3a (Salin Skenario ke HDFS), {timestamp_utc}",
        "# Peran: Data Collection Engineer (M Gus Sairi - 23051204126)",
        f"# Branch/Komit: {branch} @ {commit}",
        f"# Perintah: {command_text}",
        "",
    ]
    log_path.write_text("\n".join(header_lines) + output_text, encoding="utf-8", newline="\n")


def default_runner(cmd: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", check=False)


def compute_local_sha256(file_path: Path) -> tuple[int, str]:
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


def copy_to_hdfs(scenario: str, uas_root: str, runner) -> tuple[bool, str]:
    hdfs_dir = f"{uas_root}/{scenario}/csv"
    hdfs_dest = f"{hdfs_dir}/data.csv"
    container_src = f"/input/generated/{scenario}.csv"

    mkdir_proc = runner(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-mkdir", "-p", hdfs_dir])
    if mkdir_proc.returncode != 0:
        msg = (mkdir_proc.stderr or mkdir_proc.stdout or "mkdir gagal").strip()
        return False, msg

    put_proc = runner([
        "docker",
        "compose",
        "exec",
        "-T",
        "namenode",
        "hdfs",
        "dfs",
        "-D",
        "dfs.replication=1",
        "-put",
        "-f",
        container_src,
        hdfs_dest,
    ])
    if put_proc.returncode != 0:
        msg = (put_proc.stderr or put_proc.stdout or "put gagal").strip()
        return False, msg

    return True, hdfs_dest


def inspect_hdfs_file(hdfs_dest: str, runner) -> tuple[bool, int | None, str | None, str]:
    stat_proc = runner(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-stat", "%b", hdfs_dest])
    if stat_proc.returncode != 0:
        detail = (stat_proc.stderr or stat_proc.stdout or "berkas tidak ditemukan").strip()
        return False, None, None, detail

    try:
        hdfs_size = int(stat_proc.stdout.strip().splitlines()[-1].strip())
    except (ValueError, IndexError):
        return False, None, None, f"keluaran stat tidak valid: {stat_proc.stdout!r}"

    sha_proc = runner([
        "docker",
        "compose",
        "exec",
        "-T",
        "namenode",
        "sh",
        "-c",
        f'hdfs dfs -cat "{hdfs_dest}" | sha256sum',
    ])
    if sha_proc.returncode != 0:
        detail = (sha_proc.stderr or sha_proc.stdout or "sha256sum gagal").strip()
        return True, hdfs_size, None, detail

    tokens = sha_proc.stdout.strip().split()
    hdfs_sha = tokens[0].lower() if tokens else ""
    if len(hdfs_sha) != 64:
        return True, hdfs_size, None, f"keluaran sha256sum tidak valid: {sha_proc.stdout!r}"

    return True, hdfs_size, hdfs_sha, ""


def process_scenarios(
    scenarios: list[str],
    local_dir: Path,
    uas_root: str,
    check_only: bool = False,
    runner=default_runner,
) -> list[tuple[str, bool, str]]:
    checks: list[tuple[str, bool, str]] = []
    for scenario in scenarios:
        local_path = local_dir / f"{scenario}.csv"
        hdfs_dest = f"{uas_root}/{scenario}/csv/data.csv"

        if not local_path.is_file():
            checks.append((f"Berkas lokal {scenario} tersedia", False, f"tidak ditemukan: {local_path}"))
            continue

        local_size, local_sha = compute_local_sha256(local_path)
        if not check_only:
            copied, copy_detail = copy_to_hdfs(scenario, uas_root, runner)
            if not copied:
                checks.append((f"Salin {scenario} ke HDFS ({hdfs_dest})", False, copy_detail))
                continue

        exists, hdfs_size, hdfs_sha, inspect_detail = inspect_hdfs_file(hdfs_dest, runner)
        checks.append((
            f"Berkas HDFS {scenario} tersedia ({hdfs_dest})",
            exists,
            f"ukuran={hdfs_size}" if exists else f"tidak ditemukan: {inspect_detail}",
        ))
        checks.append((
            f"Ukuran byte {scenario} sama dengan lokal",
            exists and hdfs_size == local_size,
            f"lokal={local_size:,}, hdfs={hdfs_size:,}" if hdfs_size is not None else f"lokal={local_size:,}, hdfs=tidak_diketahui",
        ))
        checks.append((
            f"SHA-256 {scenario} sama dengan lokal",
            exists and hdfs_sha == local_sha,
            f"{hdfs_sha}" if hdfs_sha == local_sha else f"lokal={local_sha}, hdfs={hdfs_sha or inspect_detail}",
        ))

    return checks


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Salin dan verifikasi CSV skenario S1-S4 ke HDFS.")
    parser.add_argument(
        "--skenario",
        required=True,
        choices=[*SCENARIOS, "semua"],
        help="Skenario yang disalin dan diperiksa.",
    )
    parser.add_argument("--hanya-periksa", action="store_true", help="Hanya periksa berkas HDFS tanpa menyalin ulang.")
    parser.add_argument("--log", type=Path, default=None, help="Simpan hasil pemeriksaan ke log bukti (tidak boleh di results/).")
    return parser


def main(argv: list[str] | None = None, runner=default_runner, local_dir: Path | None = None) -> int:
    args = build_parser().parse_args(argv)
    log_path = resolve_repo_path(args.log) if args.log is not None else None
    if log_path is not None and is_inside_results(log_path):
        print("Kesalahan: --log tidak boleh ditulis ke folder results/.", file=sys.stderr)
        return 2

    target_scenarios = list(SCENARIOS) if args.skenario == "semua" else [args.skenario]
    resolved_local_dir = local_dir if local_dir is not None else ROOT_DIR / "data" / "generated"
    uas_root = get_uas_root()

    buffer = io.StringIO()

    def emit(line: str) -> None:
        print(line)
        buffer.write(line + "\n")

    emit(f"Target skenario   : {', '.join(target_scenarios)}")
    emit(f"Sumber lokal      : {resolved_local_dir}")
    emit(f"Akar HDFS (UAS)   : {uas_root}")
    emit(f"Mode              : {'hanya-periksa' if args.hanya_periksa else 'salin-dan-verifikasi'}")

    checks = process_scenarios(
        scenarios=target_scenarios,
        local_dir=resolved_local_dir,
        uas_root=uas_root,
        check_only=args.hanya_periksa,
        runner=runner,
    )
    for name, passed, detail in checks:
        tag = "LULUS" if passed else "GAGAL"
        emit(f"[ {tag} ] {name} ({detail})")

    all_passed = bool(checks) and all(passed for _, passed, _ in checks)
    emit(f"KESIMPULAN salin_skenario_ke_hdfs: {'LULUS' if all_passed else 'GAGAL'}")

    if log_path is not None:
        cmd_str = " ".join(["python", "scripts/salin_skenario_ke_hdfs.py", *(argv if argv is not None else sys.argv[1:])])
        write_evidence_log(log_path, cmd_str, buffer.getvalue())

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
