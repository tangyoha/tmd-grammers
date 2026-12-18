"""Release-build checks for the dynamic loader used by a packaged worker."""

import os
from pathlib import Path
import re
import subprocess
import tempfile
import zipfile


def output(*command):
    return subprocess.check_output(
        command, text=True, env={**os.environ, "LC_ALL": "C"}
    )


def check_linux(tag, audit, dynamic):
    # An auditwheel report alone exits successfully for a wheel which needs
    # newer glibc. Refuse unknown output instead of guessing a compatible tag.
    match = re.search(
        r'following platform tag:\s*"manylinux_(\d+)_(\d+)_(x86_64|aarch64)"', audit
    )
    if (
        not match
        or (int(match[1]), int(match[2])) > (2, 28)
        or not tag.endswith("_" + match[3])
    ):
        raise ValueError("auditwheel did not confirm the declared manylinux platform")
    loader = (
        "ld-linux-x86-64.so.2" if tag.endswith("_x86_64") else "ld-linux-aarch64.so.1"
    )
    allowed = {
        "libc.so.6",
        "libm.so.6",
        "libdl.so.2",
        "libpthread.so.0",
        "librt.so.1",
        "libgcc_s.so.1",
        loader,
    }
    needed = set(re.findall(r"\(NEEDED\).*?\[([^]]+)\]", dynamic))
    if (
        "libc.so.6" not in needed
        or needed - allowed
        or re.search(r"\((?:RUNPATH|RPATH)\)", dynamic)
    ):
        raise ValueError("unexpected ELF dependencies or search path")


def check_macos(libraries, commands):
    deps = [
        line.split(" (compatibility version", 1)[0].strip()
        for line in libraries.splitlines()[1:]
        if line.strip()
    ]
    if not deps or not all(
        d.startswith(("/usr/lib/", "/System/Library/Frameworks/"))
        and ".." not in Path(d).parts
        for d in deps
    ):
        raise ValueError("macOS worker requires a non-system library")
    minimum = re.findall(r"^\s*minos\s+(\d+)\.(\d+)(?:\.(\d+))?\s*$", commands, re.M)
    if (
        len(minimum) != 1
        or tuple(int(n or 0) for n in minimum[0]) > (11, 0, 0)
        or "LC_BUILD_VERSION" not in commands
        or "LC_RPATH" in commands
        or not re.search(r"^\s*platform\s+(1|macos)\s*$", commands, re.M | re.I)
    ):
        raise ValueError("incompatible macOS deployment target or search path")


def audit_worker(wheel, tag):
    if tag == "win_amd64":
        return  # PE architecture and executable bytes checked by check_wheel.
    with tempfile.TemporaryDirectory() as scratch, zipfile.ZipFile(wheel) as archive:
        binary = Path(scratch, "tdl-rust")
        binary.write_bytes(archive.read("tmd_grammers/_bin/tdl-rust"))
        if tag.startswith("manylinux_"):
            audit = output("auditwheel", "show", wheel)
            print(audit, flush=True)
            check_linux(tag, audit, output("readelf", "-d", binary))
        elif tag.startswith("macosx_"):
            check_macos(output("otool", "-L", binary), output("otool", "-l", binary))
        else:
            raise ValueError("unsupported worker platform")
