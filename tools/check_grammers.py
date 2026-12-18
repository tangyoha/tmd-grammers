"""Verify the committed Grammers source before building the account worker."""

import json
import os
import platform
import re
import subprocess
from pathlib import Path

SUBMODULE = "third_party/grammers"

TARGETS = {
    "x86_64-pc-windows-msvc": "win_amd64",
    "x86_64-unknown-linux-gnu": "manylinux_2_28_x86_64",
    "aarch64-unknown-linux-gnu": "manylinux_2_28_aarch64",
    "x86_64-apple-darwin": "macosx_11_0_x86_64",
    "aarch64-apple-darwin": "macosx_11_0_arm64",
}


def target():
    arch = {
        "x86_64": "x86_64",
        "amd64": "x86_64",
        "arm64": "aarch64",
        "aarch64": "aarch64",
    }.get(platform.machine().lower())
    suffix = {
        "Windows": "pc-windows-msvc",
        "Darwin": "apple-darwin",
        "Linux": "unknown-linux-gnu",
    }.get(platform.system())
    value = os.environ.get("TMD_TARGET", f"{arch}-{suffix}")
    if value not in TARGETS or not suffix or not value.endswith(suffix):
        raise RuntimeError("Unsupported TMD worker target or host")
    return value


TARGET = target()
LAYER = 233
CRATES = {
    "grammers-client",
    "grammers-crypto",
    "grammers-mtproto",
    "grammers-mtsender",
    "grammers-session",
    "grammers-tl-gen",
    "grammers-tl-parser",
    "grammers-tl-types",
}


def _git(root, *args):
    return subprocess.check_output(["git", *args], cwd=root, encoding="utf-8").strip()


def check_pin(root):
    checkout = root / SUBMODULE
    if not (checkout / ".git").exists():
        raise RuntimeError("Initialize the third_party/grammers Git submodule first")
    if (
        checkout.resolve() != checkout
        or Path(_git(checkout, "rev-parse", "--show-toplevel")).resolve() != checkout
    ):
        raise RuntimeError("Unexpected Grammers checkout path")
    committed = _git(root, "ls-tree", "HEAD", "--", SUBMODULE).split()
    staged = _git(root, "ls-files", "--stage", "--", SUBMODULE).split()
    if len(committed) != 4 or committed[:2] != ["160000", "commit"]:
        raise RuntimeError("No committed Grammers gitlink")
    pin = committed[2]
    if (
        staged != ["160000", pin, "0", SUBMODULE]
        or _git(checkout, "rev-parse", "HEAD") != pin
    ):
        raise RuntimeError("Grammers must match the committed submodule pin")
    if _git(checkout, "status", "--porcelain", "--untracked-files=all"):
        raise RuntimeError("Grammers submodule contains local changes")
    return pin


def check_crates(checkout, packages):
    seen = set()
    for package in packages:
        name = package["name"]
        if not name.startswith("grammers-"):
            continue
        if name not in CRATES or name in seen:
            raise RuntimeError(f"Unexpected or duplicate Grammers crate {name}")
        manifest = checkout / name / "Cargo.toml"
        if (
            package["source"] is not None
            or Path(package["manifest_path"]).resolve() != manifest
        ):
            raise RuntimeError(f"{name} must come from the pinned submodule")
        seen.add(name)
    if seen != CRATES:
        raise RuntimeError(f"Missing Grammers crates {sorted(CRATES - seen)}")


def build_dirs(root, pin):
    # Grammers revisions can have identical crate versions but incompatible
    # generators. Use a short Windows path even with shared Cargo defaults.
    cache = (root / (os.environ.get("CARGO_TARGET_DIR") or "target")).resolve()
    # Only build.build-dir interprets path templates. The two paths must agree.
    if "{" in str(cache) or "}" in str(cache):
        raise RuntimeError("Set CARGO_TARGET_DIR to a path without braces")
    path = str(cache / pin[:16])
    return {"CARGO_TARGET_DIR": path, "CARGO_BUILD_BUILD_DIR": path}


def verify(root):
    root = Path(root).resolve()
    pin = check_pin(root)
    checkout = root / SUBMODULE
    schema = checkout / "grammers-tl-types/tl/api.tl"
    layers = re.findall(r"^// LAYER (\d+)$", schema.read_text("utf-8"), re.MULTILINE)
    if layers != [str(LAYER)]:
        raise RuntimeError(f"Expected the pinned Telegram API layer {LAYER}")
    dirs = build_dirs(root, pin)
    output = subprocess.check_output(
        [
            "cargo",
            "metadata",
            "--format-version",
            "1",
            "--locked",
            "--filter-platform",
            TARGET,
        ],
        cwd=root,
        env={**os.environ, **dirs},
    )
    check_crates(checkout, json.loads(output)["packages"])
    print(f"Verified Grammers {pin} (layer {LAYER}, {len(CRATES)} local crates)")
    return TARGET, dirs


if __name__ == "__main__":
    verify(Path(__file__).resolve().parents[1])
