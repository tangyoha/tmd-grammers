"""Build one platform wheel, independent of the CPython minor version."""
import json
import os
import runpy
import subprocess
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


def remap_sources(root, target_dir):
    """Keep local Cargo and workspace directories out of compiler source locations."""
    cargo_home = (
        root / (os.environ.get("CARGO_HOME") or Path.home() / ".cargo")
    ).resolve()
    paths = [(root, "/tmd"), (cargo_home, "/cargo"), (target_dir, "/build")]
    flags = [
        f"--remap-path-prefix={path}={label}"
        for path, label in sorted(paths, key=lambda pair: len(pair[0].parts))
    ]
    # An array preserves spaces in Windows paths without shell quoting.
    return "build.rustflags=" + json.dumps(flags, ensure_ascii=False)


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version, build_data):
        if self.target_name != "wheel" or version != "standard":
            raise RuntimeError("Standard wheels only. Use python -m build --wheel.")
        root = Path(self.root).resolve()
        checks = runpy.run_path(str(root / "tools" / "check_grammers.py"))
        target, dirs = checks["verify"](root)
        target_dir = Path(dirs["CARGO_TARGET_DIR"])
        windows = target.endswith("windows-msvc")
        linux = target.endswith("linux-gnu")
        # Use the target sysroot, not the glibc installed on the runner.
        rust_target = target + ".2.28" if linux else target
        build = ["cargo", "zigbuild" if linux else "rustc",
                 "--config", remap_sources(root, target_dir),
                 "--locked", "--release", "--bin", "tdl-rust",
                 "--target", rust_target, "--target-dir", str(target_dir)]
        if windows:
            build.extend(["--", "-Clink-arg=/Brepro"])
        else:
            dirs["CARGO_PROFILE_RELEASE_STRIP"] = "symbols"
            if not linux:
                dirs["MACOSX_DEPLOYMENT_TARGET"] = "11.0"
        subprocess.run(build, cwd=root, env={**os.environ, **dirs}, check=True)
        binary = "tdl-rust.exe" if windows else "tdl-rust"
        self.executable = target_dir / target / "release" / binary
        build_data["pure_python"] = False
        build_data["tag"] = "py3-none-" + checks["TARGETS"][target]
        build_data["force_include"][str(self.executable)] = "tmd_grammers/_bin/" + binary

    def finalize(self, version, build_data, artifact_path):
        artifact = Path(artifact_path)
        try:
            checks = runpy.run_path(str(Path(self.root) / "tools" / "check_wheel.py"))
            checks["check_wheel"](artifact, self.executable)
        except BaseException:
            # Never leave a failed wheel where an installer could pick it up.
            if (
                artifact.suffix == ".whl"
                and artifact.parent.resolve() == Path(self.directory).resolve()
            ):
                artifact.unlink(missing_ok=True)
            raise
