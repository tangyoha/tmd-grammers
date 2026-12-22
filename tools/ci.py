"""Local and hosted build gates. No publishing commands or credentials."""

import argparse
import hashlib
import os
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from pathlib import Path

from check_grammers import TARGET, TARGETS, check_pin
from check_pypi import verify_published
from check_wheel import BINARY_MEMBER, check_wheel
from native_audit import audit_worker

ROOT = Path(__file__).resolve().parents[1]
VERSIONS = ("3.11", "3.12", "3.13", "3.14", "3.15")


def require(ok, reason):
    if not ok:
        raise SystemExit(reason)


def version():
    py = tomllib.loads((ROOT / "pyproject.toml").read_text("utf-8"))["project"]
    rust = tomllib.loads((ROOT / "Cargo.toml").read_text("utf-8"))["package"]
    require(
        rust["version"] == py["version"] and py["name"] == "tmd-grammers",
        "Engine version mismatch",
    )
    return rust["version"]


def run(*cmd):
    print("+", *map(str, cmd), flush=True)
    subprocess.run(cmd, cwd=ROOT, check=True)


def test_rust():
    check_pin(ROOT)
    run("cargo", "fmt", "--check")
    run("cargo", "clippy", "--locked", "--all-targets", "--", "-D", "warnings")
    run("cargo", "test", "--locked")
    run(
        "cargo",
        "test",
        "--locked",
        "--manifest-path",
        "crates/desktop-download/Cargo.toml",
    )


def test_fork():
    check_pin(ROOT)
    # The upstream integration tests can connect to Telegram. Only run the
    # deterministic in-process, loopback and documentation suites here.
    args = (
        "cargo",
        "test",
        "--locked",
        "--manifest-path",
        "third_party/grammers/Cargo.toml",
        "-p",
        "grammers-mtproto",
        "-p",
        "grammers-mtsender",
    )
    run(*args, "--lib")
    run(*args, "--lib", "--features", "grammers-mtsender/proxy")
    run(*args, "--doc", "--features", "grammers-mtsender/proxy")
    # Cargo exits successfully even if an exact test filter matches nothing.
    case = "two_factor_auth::tests::rejects_left_padded_short_parameters"
    result = subprocess.run(
        [
            "cargo", "test", "--locked", "--manifest-path",
            "third_party/grammers/Cargo.toml", "-p", "grammers-crypto",
            "--lib", case, "--", "--exact", "--format", "pretty", "--color", "never",
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        text=True,
    )
    print(result.stdout, flush=True)
    result.check_returncode()
    require(f"test {case} ... ok" in result.stdout, "Missing two-factor regression test")


def wheel_name(tag):
    return f"tmd_grammers-{version()}-py3-none-{tag}.whl"


def build(out):
    check_pin(ROOT)
    out.mkdir(parents=True, exist_ok=True)
    run(
        sys.executable,
        "-m",
        "unittest",
        "discover",
        "-s",
        "tests",
        "-p",
        "test_build*.py",
    )
    run(sys.executable, "-m", "build", "--no-isolation", "--wheel", "--outdir", out)
    wheel = out / wheel_name(TARGETS[TARGET])
    check_wheel(wheel)
    audit_worker(wheel, TARGETS[TARGET])
    return wheel


def installed(out, versions):
    wheel = out / wheel_name(TARGETS[TARGET])
    check_wheel(wheel)
    for minor in versions:
        with tempfile.TemporaryDirectory(prefix="sdk-") as folder:
            env = Path(folder) / "venv"
            run("uv", "venv", "--python", minor, env)
            python = env / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
            run(
                "uv",
                "pip",
                "install",
                "--python",
                python,
                "--no-cache",
                "--no-index",
                wheel,
            )
            member = (
                BINARY_MEMBER if os.name == "nt" else BINARY_MEMBER.removesuffix(".exe")
            )
            (worker,) = env.rglob(member)
            check_wheel(wheel, expected_executable=worker)
            run(
                python,
                "-I",
                "-c",
                f"import sys,importlib.metadata as m; "
                f"assert sys.version_info[:2]=={tuple(map(int, minor.split('.')))}; "
                f"assert m.version('tmd-grammers')=={version()!r}",
            )
            run(
                python,
                "-m",
                "unittest",
                "discover",
                "-s",
                "tests",
                "-p",
                "test_user*.py",
            )
            run(
                python,
                "-m",
                "unittest",
                "discover",
                "-s",
                "tests",
                "-p",
                "test_journal.py",
            )
            print(f"Installed SDK verified for {TARGET} CPython {minor}", flush=True)


def assemble(folder):
    # Native archives are mechanically derived from validated wheels. Never
    # select an unrelated executable from a build directory.
    require(
        {p.name for p in folder.iterdir()} == {wheel_name(t) for t in TARGETS.values()},
        "Expected exactly five wheels in a clean directory",
    )
    native_archives(folder, TARGETS.values())


def native_archives(folder, tags):
    for tag in tags:
        wheel = folder / wheel_name(tag)
        check_wheel(wheel)
        binary = (
            BINARY_MEMBER if tag == "win_amd64" else BINARY_MEMBER.removesuffix(".exe")
        )
        with zipfile.ZipFile(wheel) as archive:
            native = folder / f"tdl-rust-{version()}-{tag}.zip"
            with zipfile.ZipFile(native, "x", compression=zipfile.ZIP_DEFLATED) as out:
                for member in [binary] + sorted(
                    n for n in archive.namelist() if "/licenses/" in n
                ):
                    name = Path(member).name
                    info = zipfile.ZipInfo(name)
                    info.create_system = 3
                    info.external_attr = (
                        0o100755 if member == binary else 0o100644
                    ) << 16
                    out.writestr(
                        info, archive.read(member), compress_type=zipfile.ZIP_DEFLATED
                    )
    sums = [
        hashlib.sha256(p.read_bytes()).hexdigest() + "  " + p.name
        for p in sorted(folder.iterdir())
    ]
    (folder / "SHA256SUMS").write_text(
        "\n".join(sums) + "\n", encoding="ascii", newline="\n"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "phase",
        choices=["rust", "fork", "build", "installed", "assemble", "published", "check-tag"],
    )
    parser.add_argument("--out", type=Path, default=ROOT / "dist")
    parser.add_argument("--versions", nargs="+", choices=VERSIONS, default=VERSIONS)
    parser.add_argument("--tag")
    args = parser.parse_args()
    output = args.out.resolve()
    os.environ.setdefault("RUST_TEST_THREADS", "2")
    os.environ["PYTHONUTF8"] = "1"
    for key in (
        "PYTHONPATH",
        "PYTHONHOME",
        "TMD_PROFILE_DIR",
        "TMD_KEY_FILE",
        "TELEGRAM_API_ID",
        "TELEGRAM_API_HASH",
        "BOT_TOKEN",
    ):
        os.environ.pop(key, None)
    os.environ["PYTHONNOUSERSITE"] = "1"
    if args.phase == "check-tag":
        require(args.tag == f"v{version()}", "Unexpected tag")
    elif args.phase == "rust":
        test_rust()
    elif args.phase == "fork":
        test_fork()
    elif args.phase == "build":
        build(output)
    elif args.phase == "installed":
        installed(output, args.versions)
    elif args.phase == "assemble":
        assemble(output)
    elif args.phase == "published":
        verify_published(
            {wheel_name(tag) for tag in TARGETS.values()},
            os.environ.get("TESTED_WHEELS", ""),
        )


if __name__ == "__main__":
    main()
