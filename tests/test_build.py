"""Offline checks for dependency provenance and the wheel-only release."""

import importlib.util
import json
import os
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from tools import check_grammers as sources
from tools import check_wheel as wheel
from tools import native_audit


@unittest.skipUnless(
    importlib.util.find_spec("hatchling"), "requires build environment"
)
class HookTests(unittest.TestCase):
    def setUp(self):
        from hatch_build import CustomBuildHook

        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name).resolve()
        self.root = Path(__file__).resolve().parents[1]
        self.hook = CustomBuildHook(
            str(self.root), {}, None, None, str(self.directory), "wheel"
        )

    def test_editable_rejected_before_compiling(self):
        with patch("hatch_build.subprocess.run") as cargo:
            with self.assertRaisesRegex(RuntimeError, "Standard wheels only"):
                self.hook.initialize("editable", {})
            cargo.assert_not_called()

    def test_sdist_rejected_before_compiling(self):
        sdist = type(self.hook)(
            str(self.root), {}, None, None, str(self.directory), "sdist"
        )
        with patch("hatch_build.subprocess.run") as cargo:
            with self.assertRaisesRegex(RuntimeError, "Standard wheels only"):
                sdist.initialize("standard", {})
            cargo.assert_not_called()

    def cargo_command(self, setting, pin):
        shared = str(self.directory / "shared intermediate files")
        with patch.dict(
            os.environ, {"CARGO_TARGET_DIR": setting, "CARGO_BUILD_BUILD_DIR": shared}
        ), patch(
            "hatch_build.runpy.run_path",
            return_value={
                "verify": lambda root: (sources.TARGET, sources.build_dirs(root, pin)), "TARGETS":sources.TARGETS
            },
        ), patch(
            "hatch_build.subprocess.run"
        ) as cargo:
            data = {"force_include": {}}
            self.hook.initialize("standard", data)
            self.assertEqual(os.environ["CARGO_BUILD_BUILD_DIR"], shared)
            self.assertEqual(os.environ["CARGO_TARGET_DIR"], setting)
            return cargo.call_args, data

    def test_cargo_output_stays_relative_to_root(self):
        pin = "a" * 40
        for setting, expected in [("", "target"), ("my-target", "my-target")]:
            call, data = self.cargo_command(setting, pin)
            args = call.args[0]
            linux = sources.TARGET.endswith("linux-gnu")
            windows = sources.TARGET.endswith("windows-msvc")
            self.assertEqual(args[:2], ["cargo", "zigbuild" if linux else "rustc"])
            if windows:
                self.assertEqual(args[-2:], ["--", "-Clink-arg=/Brepro"])
            else:
                self.assertTrue(data["tag"].endswith(sources.TARGETS[sources.TARGET]))
            target = self.root / expected / pin[:16]
            self.assertEqual(Path(args[args.index("--target-dir") + 1]), target)
            exe = target / sources.TARGET / "release" / ("tdl-rust.exe" if windows else "tdl-rust")
            self.assertEqual(
                data["force_include"][str(exe)], "tmd_grammers/_bin/" + exe.name
            )

    def test_grammers_pins_isolate_generated_types_and_executables(self):
        base = self.directory / "cache with spaces"
        for pin in ["1" * 40, "2" * 40]:
            call, _ = self.cargo_command(str(base), pin)
            args = call.args[0]
            target = base / pin[:16]
            self.assertEqual(Path(args[args.index("--target-dir") + 1]), target)
            self.assertEqual(call.kwargs["env"]["CARGO_BUILD_BUILD_DIR"], str(target))
            self.assertEqual(call.kwargs["env"]["CARGO_TARGET_DIR"], str(target))
            flags = json.loads(args[args.index("--config") + 1].split("=", 1)[1])
            self.assertIn(f"--remap-path-prefix={target}=/build", flags)

    def test_failed_wheel_is_removed_from_the_output_directory(self):
        self.hook.executable = self.directory / "worker.exe"
        path = self.directory / "tmd_grammers-0.1.1-py3-none-win_amd64.whl"
        path.write_bytes(b"broken")
        with self.assertRaises(zipfile.BadZipFile):
            self.hook.finalize("standard", {}, str(path))
        self.assertFalse(path.exists())

    def test_remap_flags_preserve_spaces_and_override_broad_prefixes(self):
        from hatch_build import remap_sources

        cache = self.root / "a cache with spaces" / "cargo"
        with patch.dict(os.environ, {"CARGO_HOME": str(cache)}):
            arg = remap_sources(self.root, self.root / "target")
        key, encoded = arg.split("=", 1)
        self.assertEqual(key, "build.rustflags")
        flags = json.loads(encoded)
        self.assertEqual(flags[0], f"--remap-path-prefix={self.root}=/tmd")
        self.assertIn(f"--remap-path-prefix={cache}=/cargo", flags)

    def test_failed_validation_leaves_other_directories_alone(self):
        self.hook.executable = self.directory / "worker.exe"
        path = self.directory / "archive" / "tmd_grammers-0.1.1-py3-none-win_amd64.whl"
        path.parent.mkdir()
        path.write_bytes(b"broken")
        with self.assertRaises(zipfile.BadZipFile):
            self.hook.finalize("standard", {}, str(path))
        self.assertEqual(path.read_bytes(), b"broken")


class SourceTests(unittest.TestCase):
    def test_cargo_cannot_expand_templates_in_the_pinned_cache(self):
        for name in ["build-{workspace-path-hash}", "build-{", "build-}"]:
            with patch.dict(os.environ, {"CARGO_TARGET_DIR": name}):
                with self.assertRaisesRegex(RuntimeError, "CARGO_TARGET_DIR"):
                    sources.build_dirs(Path.cwd(), "d" * 40)

    def test_metadata_uses_the_same_cache_as_the_compiler(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            schema = root / sources.SUBMODULE / "grammers-tl-types/tl/api.tl"
            schema.parent.mkdir(parents=True)
            schema.write_text(f"// LAYER {sources.LAYER}\n", encoding="utf-8")
            pin = "3" * 40
            with patch.dict(
                os.environ,
                {"CARGO_TARGET_DIR": "local", "CARGO_BUILD_BUILD_DIR": "shared"},
            ), patch.object(sources, "check_pin", return_value=pin), patch.object(
                sources, "check_crates"
            ), patch.object(
                sources.subprocess, "check_output", return_value=b'{"packages":[]}'
            ) as metadata:
                target, dirs = sources.verify(root)
            self.assertEqual(target, sources.TARGET)
            for key in ("CARGO_TARGET_DIR", "CARGO_BUILD_BUILD_DIR"):
                self.assertEqual(dirs[key], str(root / "local" / pin[:16]))
                self.assertEqual(metadata.call_args.kwargs["env"][key], dirs[key])

    def test_require_one_copy_of_each_crate_in_the_checkout(self):
        checkout = Path(__file__).resolve().parents[1] / sources.SUBMODULE
        packages = [
            {
                "name": name,
                "source": None,
                "manifest_path": str(checkout / name / "Cargo.toml"),
            }
            for name in sorted(sources.CRATES)
        ]
        sources.check_crates(checkout, packages)
        for invalid in [
            packages[1:],
            packages + [packages[0]],
            packages + [{"name": "grammers-unexpected"}],
            [dict(packages[0], source="registry+example")] + packages[1:],
            [dict(packages[0], manifest_path=str(checkout / "Cargo.toml"))]
            + packages[1:],
        ]:
            with self.assertRaises(RuntimeError):
                sources.check_crates(checkout, invalid)


class WheelTests(unittest.TestCase):
    prefix = "tmd_grammers-0.1.1.dist-info/"

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "tmd_grammers-0.1.1-py3-none-win_amd64.whl"
        self.worker = Path(temp.name) / "worker.exe"
        self.worker.write_bytes(
            b"MZ"
            + bytes(58)
            + (64).to_bytes(4, "little")
            + b"PE\0\0\x64\x86"
            + bytes(18)
            + b"\x0b\x02"
        )
        self.members = {name: b"test" for name in wheel.PACKAGE_MEMBERS}
        self.members.update(
            {self.prefix + name: b"test" for name in wheel.DIST_INFO_RELATIVE_MEMBERS}
        )
        self.members[wheel.BINARY_MEMBER] = self.worker.read_bytes()
        self.members[self.prefix + "METADATA"] = b"Name: tmd-grammers\nVersion: 0.1.1\n"
        self.members[
            self.prefix + "WHEEL"
        ] = b"Root-Is-Purelib: false\nTag: py3-none-win_amd64\n"
        self.record = self.prefix + "RECORD"
        self.members[self.record] = "".join(
            f"{name},{wheel._digest(data)},{len(data)}\n"
            if name != self.record
            else f"{name},,\n"
            for name, data in self.members.items()
        ).encode()

    def write(self, members):
        with zipfile.ZipFile(self.path, "w") as archive:
            for name, data in members.items():
                archive.writestr(name, data)

    def test_valid_wheel_and_replaced_worker(self):
        self.write(self.members)
        wheel.check_wheel(self.path, self.worker)
        self.worker.write_bytes(self.worker.read_bytes() + b"changed")
        with self.assertRaisesRegex(wheel.WheelValidationError, "Cargo output"):
            wheel.check_wheel(self.path, self.worker)

    def test_reject_bad_inventory_record_metadata_and_binary(self):
        record = self.members[self.record]
        for name, value, reason in [
            ("tmd_grammers/private.dpapi", b"synthetic", "unexpected"),
            ("../extra.py", b"", "unexpected"),
            (
                self.prefix + "licenses/third_party/grammers/LICENSE-MIT",
                None,
                "Missing",
            ),
            (self.record, b"", "Incomplete"),
            (self.record, record + record, "duplicate"),
            (self.record, record.replace(b"sha256=", b"", 1), "SHA-256"),
            ("tmd_grammers/client.py", b"changed", "SHA-256"),
            (self.prefix + "METADATA", b"Version: 0.1.1\n", "name or version"),
            (self.prefix + "WHEEL", b"Root-Is-Purelib: true\n", "platform"),
            (wheel.BINARY_MEMBER, b"MZ", "PE32"),
        ]:
            with self.subTest(name=name, reason=reason):
                copy = self.members.copy()
                if value is None:
                    del copy[name]
                else:
                    copy[name] = value
                self.write(copy)
                with self.assertRaisesRegex(wheel.WheelValidationError, reason):
                    wheel.check_wheel(self.path)


class NativeAuditTests(unittest.TestCase):
    def test_linux_dependencies_and_glibc_must_match_tag(self):
        tag = "manylinux_2_28_aarch64"
        audit = f'with the following platform tag: "{tag}".'
        deps = "(NEEDED) Shared library: [libc.so.6]"
        native_audit.check_linux(tag, audit, deps)
        for report, libraries in [
            ("", deps),
            (audit.replace("2_28", "2_34"), deps),
            (audit.replace("aarch64", "x86_64"), deps),
            (audit, deps + "\n(NEEDED) Shared library: [liblocal.so]"),
            (audit, deps + "\n(RUNPATH) Library runpath: [/tmp]"),
        ]:
            with self.assertRaises(ValueError):
                native_audit.check_linux(tag, report, libraries)

    def test_macos_target_and_linkage_must_be_portable(self):
        libs = "tdl-rust:\n  /usr/lib/libSystem.B.dylib (compatibility version 1.0.0)"
        commands = " cmd LC_BUILD_VERSION\n platform 1\n minos 11.0\n sdk 15.5"
        native_audit.check_macos(libs, commands)
        native_audit.check_macos(libs, commands.replace("platform 1", "platform MACOS"))
        for altered, flags in [
            (libs, commands.replace("11.0", "11.0.1")),
            (libs, commands.replace("platform 1", "platform 2")),
            (libs, commands + "\ncmd LC_RPATH"),
            (libs.replace("/usr/lib", "/opt/homebrew"), commands),
            (libs, ""),
        ]:
            with self.assertRaises(ValueError):
                native_audit.check_macos(altered, flags)
