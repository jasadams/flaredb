#!/usr/bin/env python3
"""Collect a trusted, native GNU/Linux executable's scratch-image filesystem."""

import argparse
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys


MACHINES = {"Advanced Micro Devices X86-64": "amd64", "AArch64": "arm64"}


def command(*args):
    result = subprocess.run(args, text=True, capture_output=True, env={**os.environ, "LC_ALL": "C"})
    if result.returncode:
        raise ValueError(f"{' '.join(map(str, args))} failed: {result.stdout}{result.stderr}")
    return result.stdout


def elf(path):
    header = command("readelf", "-hW", str(path))
    machine = re.search(r"^\s*Machine:\s*(.+)$", header, re.MULTILINE)
    if not machine or machine[1] not in MACHINES or not re.search(r"Class:\s+ELF64", header):
        raise ValueError(f"unsupported ELF architecture: {path}")
    return MACHINES[machine[1]]


def closure(binary, architecture):
    """ldd resolves the native loader's full closure, including RUNPATH semantics."""
    program = command("readelf", "-lW", str(binary))
    match = re.search(r"\[Requesting program interpreter: ([^\]]+)\]", program)
    if not match or not match[1].startswith("/"):
        raise ValueError(f"expected an absolute GNU ELF interpreter: {binary}")
    interpreter = Path(match[1])
    if not interpreter.is_file():
        raise ValueError(f"missing ELF interpreter: {interpreter}")
    output = command("ldd", str(binary))
    if "not found" in output:
        raise ValueError(f"unresolved shared-library dependency:\n{output}")
    libraries = {interpreter}
    resolved_names = {interpreter.name}
    for line in output.splitlines():
        line = line.strip()
        if not line or line.startswith("linux-vdso.so."):
            continue
        if "=>" in line:
            name, value = line.split("=>", 1)
            resolved_names.add(name.strip())
        else:
            value = line
        match = re.fullmatch(r"(/\S+)\s+\(0x[0-9a-fA-F]+\)", value.strip())
        if not match:
            raise ValueError(f"unrecognized dependency resolution: {line}")
        path = Path(match[1])
        if not path.is_file():
            raise ValueError(f"missing resolved dependency: {path}")
        libraries.add(path)
        resolved_names.add(path.name)
    # Check every transitive object, rather than assuming ldd's list is complete.
    for path in sorted(libraries | {binary}):
        if elf(path) != architecture:
            raise ValueError(f"ELF architecture mismatch: {path}; expected {architecture}")
        dynamic = command("readelf", "-dW", str(path))
        for name in re.findall(r"\(NEEDED\).*\[([^\]]+)\]", dynamic):
            if name not in resolved_names:
                raise ValueError(f"unresolved shared-library dependency {name} required by {path}")
    return libraries


class Rootfs:
    def __init__(self, destination):
        self.destination = destination
        self.copied = set()

    def copy(self, source):
        """Preserve both file and parent-directory symlinks at their absolute paths."""
        source = Path(os.path.abspath(source))
        if source == Path("/") or source in self.copied:
            return
        if not source.exists():
            raise ValueError(f"missing runtime file or broken symlink: {source}")
        self.copied.add(source)
        self.copy(source.parent)
        # Never follow an absolute symlink in the staging tree on the host.
        # Write through the source parent's resolved path while retaining aliases.
        target = self.destination / source.parent.resolve().relative_to("/") / source.name
        if source.is_symlink():
            link = os.readlink(source)
            self.copy(Path(link) if os.path.isabs(link) else source.parent / link)
            if not target.is_symlink():
                target.symlink_to(link)
            elif os.readlink(target) != link:
                raise ValueError(f"conflicting runtime symlink: {target}")
        elif source.is_dir():
            target.mkdir(exist_ok=True)
            target.chmod(0o755)
        else:
            shutil.copy2(source, target)

    def write(self, path, content):
        destination = self.destination / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(content)
        destination.chmod(0o644)


def package(binary, destination, ca_bundle, expected_arch=None):
    binary = binary.absolute()
    architecture = elf(binary)
    if expected_arch and architecture != expected_arch:
        raise ValueError(f"ELF architecture mismatch: {architecture}; expected {expected_arch}")
    libraries = closure(binary, architecture)
    if not ca_bundle.is_file() or ca_bundle.stat().st_size == 0:
        raise ValueError(f"missing or empty CA bundle: {ca_bundle}")
    if destination.exists() and any(destination.iterdir()):
        raise ValueError(f"runtime destination must be empty: {destination}")
    destination.mkdir(parents=True, exist_ok=True)
    rootfs = Rootfs(destination)
    for library in sorted(libraries):
        rootfs.copy(library)
    executable = destination / "usr/local/bin/flaredb"
    executable.parent.mkdir(parents=True, exist_ok=True)
    # Keep the actual executable path so $ORIGIN RPATH/RUNPATH stays valid.
    # The loader resolves /proc/self/exe through the public entrypoint symlink.
    rootfs.copy(binary)
    if binary != Path("/usr/local/bin/flaredb"):
        executable.symlink_to(binary)
    certificates = destination / "etc/ssl/certs/ca-certificates.crt"
    certificates.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(ca_bundle, certificates)
    certificates.chmod(0o644)
    # glibc >= 2.34 includes the files and DNS NSS backends in libc itself.
    rootfs.write("etc/nsswitch.conf", "passwd: files\ngroup: files\nhosts: files dns\n")
    rootfs.write("etc/passwd", "flaredb:x:10001:10001:FlareDB:/tmp:/sbin/nologin\n")
    rootfs.write("etc/group", "flaredb:x:10001:\n")
    rootfs.write("etc/hosts", "127.0.0.1 localhost\n::1 localhost\n")
    # Container engines replace hosts/resolv.conf with runtime network settings.
    rootfs.write("etc/resolv.conf", "# Supplied by the container runtime.\n")
    for name, mode in (("data", 0o750), ("config", 0o750), ("tmp", 0o1777)):
        directory = destination / name
        directory.mkdir(exist_ok=True)
        directory.chmod(mode)
    print(f"Packaged {architecture} GNU ELF with {len(libraries)} runtime library paths into {destination}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--ca-bundle", type=Path, default=Path("/etc/ssl/certs/ca-certificates.crt"))
    parser.add_argument("--target-arch", choices=("amd64", "arm64"))
    args = parser.parse_args()
    try:
        package(args.binary, args.destination, args.ca_bundle, args.target_arch)
    except (ValueError, OSError) as error:
        print(f"runtime packaging failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
