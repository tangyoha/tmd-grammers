"""Check a platform wheel without installing or extracting it."""

import argparse
import base64
import csv
import hashlib
import io
import re
import stat
import zipfile
from email.parser import Parser
from pathlib import Path

DIST_NAME = "tmd_grammers"
EXPECTED_TAG = "py3-none-win_amd64"
BINARY_MEMBER = "tmd_grammers/_bin/tdl-rust.exe"

PACKAGE_MEMBERS = frozenset(
    (
        "tmd_grammers/__init__.py",
        "tmd_grammers/client.py",
        "tmd_grammers/login.py",
        "tmd_grammers/protocol.py",
        "tmd_grammers/user.py",
        "tmd_grammers/journal.py",
        "tmd_grammers/publish.py",
        "tmd_grammers/reconcile.py",
        BINARY_MEMBER,
    )
)

DIST_INFO_RELATIVE_MEMBERS = frozenset(
    (
        "METADATA",
        "WHEEL",
        "RECORD",
        "licenses/LICENSE",
        "licenses/third_party/grammers/LICENSE-MIT",
        "licenses/third_party/grammers/LICENSE-APACHE",
    )
)


class WheelValidationError(ValueError):
    """The artifact is inconsistent with the platform wheel contract."""


def _digest(data):
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
    return "sha256=" + digest.decode("ascii")


def _validate_record(archive, names, record, executable, binary):
    # Require every member to be listed exactly once. Only RECORD is unhashed.
    rows = csv.reader(io.StringIO(archive.read(record).decode("utf-8")), strict=True)
    remaining = set(names)
    for row in rows:
        if len(row) != 3 or row[0] not in remaining:
            raise WheelValidationError("Malformed or duplicate RECORD entry")
        name, digest, size = row
        remaining.remove(name)
        if name == record:
            if digest or size:
                raise WheelValidationError("RECORD must omit its own digest and size")
            continue
        data = executable if name == binary else archive.read(name)
        if not data or size != str(len(data)) or digest != _digest(data):
            raise WheelValidationError(f"Invalid size or SHA-256 for {name}")
    if remaining:
        raise WheelValidationError("Incomplete RECORD")


def _validate_metadata(archive, prefix, version, tag):
    wheel = Parser().parsestr(archive.read(prefix + "WHEEL").decode("utf-8"))
    meta = Parser().parsestr(archive.read(prefix + "METADATA").decode("utf-8"))
    if wheel.get_all("Tag") != [tag] or wheel.get_all("Root-Is-Purelib") != ["false"]:
        raise WheelValidationError("Unexpected wheel platform")
    if meta.get_all("Name") != ["tmd-grammers"] or meta.get_all("Version") != [version]:
        raise WheelValidationError("Wrong package name or version")


def _validate_binary(data, tag):
    if "manylinux" in tag:
        machine = 183 if tag.endswith("aarch64") else 62
        if (
            data[:6] != b"\x7fELF\x02\x01"
            or int.from_bytes(data[18:20], "little") != machine
            or int.from_bytes(data[16:18], "little") not in (2, 3)
        ):
            raise WheelValidationError(
                "Expected a Linux ELF64 worker of the tagged architecture"
            )
        for major, minor in re.findall(rb"GLIBC_(\d+)\.(\d+)", data):
            if (int(major), int(minor)) > (2, 28):
                raise WheelValidationError("Worker requires a newer glibc")
        return
    if "macosx" in tag:
        cpu = 0x0100000C if tag.endswith("arm64") else 0x01000007
        if (
            data[:4] != b"\xcf\xfa\xed\xfe"
            or int.from_bytes(data[4:8], "little") != cpu
            or int.from_bytes(data[12:16], "little") != 2
        ):
            raise WheelValidationError(
                "Expected a macOS executable of the tagged architecture"
            )
        return
    offset = int.from_bytes(data[60:64], "little")
    if (
        data[:2] != b"MZ"
        or offset < 64
        or data[offset : offset + 6] != b"PE\0\0\x64\x86"
        or data[offset + 24 : offset + 26] != b"\x0b\x02"
    ):
        raise WheelValidationError("Expected a Windows AMD64 PE32+ worker")


def check_wheel(path, expected_executable=None):
    path = Path(path)
    match = re.fullmatch(
        rf"{DIST_NAME}-([A-Za-z0-9][A-Za-z0-9_.+!]*)-(py3-none-(?:win_amd64|manylinux_2_28_(?:x86_64|aarch64)|macosx_11_0_(?:x86_64|arm64)))\.whl",
        path.name,
    )
    if not match:
        raise WheelValidationError("Unexpected wheel name or platform tag")
    version, tag = match.groups()
    binary = (
        BINARY_MEMBER if tag == EXPECTED_TAG else BINARY_MEMBER.removesuffix(".exe")
    )
    prefix = f"{DIST_NAME}-{version}.dist-info/"
    names = (
        (PACKAGE_MEMBERS - {BINARY_MEMBER})
        | {binary}
        | {prefix + name for name in DIST_INFO_RELATIVE_MEMBERS}
    )
    with zipfile.ZipFile(path) as archive:
        # An exact list rejects traversal, stray credentials and case aliases.
        entries = archive.infolist()
        if len(entries) != len(names) or set(archive.namelist()) != names:
            raise WheelValidationError("Missing, duplicate or unexpected wheel member")
        for info in entries:
            if info.orig_filename != info.filename or stat.S_IFMT(
                info.external_attr >> 16
            ) not in (0, stat.S_IFREG):
                raise WheelValidationError("Invalid wheel path or member type")
        executable = archive.read(binary)
        if (
            tag != EXPECTED_TAG
            and not (archive.getinfo(binary).external_attr >> 16) & 0o111
        ):
            raise WheelValidationError("Missing worker executable bit")
        _validate_binary(executable, tag)
        if (
            expected_executable is not None
            and Path(expected_executable).read_bytes() != executable
        ):
            raise WheelValidationError("Packaged worker differs from Cargo output")
        _validate_metadata(archive, prefix, version, tag)
        _validate_record(archive, names, prefix + "RECORD", executable, binary)
    print(
        f"Verified {path.name} ({len(names)} members, {len(executable)} worker bytes)"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheels", nargs="+", type=Path)
    for wheel in parser.parse_args().wheels:
        try:
            check_wheel(wheel)
        except (OSError, ValueError, csv.Error, zipfile.BadZipFile) as error:
            parser.exit(1, f"Invalid wheel {wheel.name}: {error}\n")
