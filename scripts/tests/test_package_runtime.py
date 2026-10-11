"""Native ELF packaging regressions; fixture compilation uses the shared queue."""

import importlib.util
import os
import re
from pathlib import Path
import shutil
import subprocess
import tempfile
import tarfile
import uuid
import unittest

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts/package-runtime.py"
spec = importlib.util.spec_from_file_location("package_runtime", SCRIPT)
packaging = importlib.util.module_from_spec(spec)
spec.loader.exec_module(packaging)


def resolve_in_root(root, path):
    """Resolve absolute and relative symlinks against the packaged root, not host /."""
    pending = list(Path(path).parts[1:])
    parts = []
    links = 0
    while pending:
        part = pending.pop(0)
        if part == "..":
            parts.pop()
            continue
        if part == ".":
            continue
        candidate = root.joinpath(*parts, part)
        if candidate.is_symlink():
            links += 1
            if links > 40:
                raise AssertionError(f"symlink loop: {path}")
            link = Path(os.readlink(candidate))
            if link.is_absolute():
                parts = []
                pending = list(link.parts[1:]) + pending
            else:
                pending = list(link.parts) + pending
        else:
            parts.append(part)
    return root.joinpath(*parts)


class RuntimePackagingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixtures = tempfile.TemporaryDirectory(prefix="flaredb-elf-")
        cls.fixture = Path(cls.fixtures.name)
        sources = {
            "leaf.c": "int leaf(void) { return 42; }\n",
            "middle.c": "extern int leaf(void); int middle(void) { return leaf(); }\n",
            "main.c": '#include <stdio.h>\n#include <unistd.h>\nextern int middle(void); int main(int argc, char **argv) { (void)argv; if (argc > 1) { if (getuid() != 10001 || getgid() != 10001) return 2; const char *paths[] = {"/data/check", "/config/check", "/tmp/check"}; for (int i = 0; i < 3; i++) { FILE *f = fopen(paths[i], "w"); if (!f) { perror(paths[i]); return 3; } if (fputs("writable", f) < 0 || fclose(f) != 0) return 4; } } printf("%d\\n", middle()); return 0; }\n',
        }
        for name, content in sources.items():
            (cls.fixture / name).write_text(content)
        commands = [
            ["cc", "-shared", "-fPIC", "leaf.c", "-Wl,-soname,libfixture_leaf.so", "-o", "libfixture_leaf.so.1"],
            ["cc", "-shared", "-fPIC", "middle.c", "-L.", "-lfixture_leaf", "-Wl,-rpath,$ORIGIN", "-Wl,-soname,libfixture_middle.so", "-o", "libfixture_middle.so.1"],
            ["cc", "main.c", "-L.", "-lfixture_middle", "-Wl,-rpath,$ORIGIN", "-o", "fixture"],
        ]
        for index, command in enumerate(commands):
            subprocess.run([str(REPO / "scripts/dev-build"), *command], cwd=cls.fixture, check=True)
            if index == 0:
                (cls.fixture / "libfixture_leaf.so").symlink_to("libfixture_leaf.so.1")
            elif index == 1:
                (cls.fixture / "libfixture_middle.so").symlink_to("libfixture_middle.so.1")

    @classmethod
    def tearDownClass(cls):
        cls.fixtures.cleanup()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="flaredb-package-")
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.source = self.directory / "source"
        shutil.copytree(self.fixture, self.source, symlinks=True)
        self.binary = self.source / "fixture"
        self.root = self.directory / "root"
        self.ca = self.directory / "ca.crt"
        self.ca.write_text("fixture certificate bundle\n")

    def run_packaging(self, *extra):
        return subprocess.run(
            ["python3", str(SCRIPT), str(self.binary), str(self.root), "--ca-bundle", str(self.ca), *extra],
            capture_output=True, text=True,
        )

    def test_complete_closure_symlinks_and_permissions(self):
        architecture = packaging.elf(self.binary)
        libraries = packaging.closure(self.binary, architecture)
        result = self.run_packaging("--target-arch", architecture)
        self.assertEqual(result.returncode, 0, result.stderr)
        for path in libraries:
            resolved = resolve_in_root(self.root, path)
            self.assertTrue(resolved.is_file(), str(path))
            self.assertEqual(packaging.elf(resolved), architecture)
        for name in ("leaf", "middle"):
            link = self.root / (self.source / f"libfixture_{name}.so").relative_to("/")
            self.assertTrue(link.is_symlink())
            self.assertEqual(os.readlink(link), f"libfixture_{name}.so.1")
        self.assertEqual((self.root / "tmp").stat().st_mode & 0o7777, 0o1777)
        for name in ("data", "config"):
            self.assertEqual((self.root / name).stat().st_mode & 0o7777, 0o750)
        self.assertEqual((self.root / "etc/ssl/certs/ca-certificates.crt").read_bytes(), self.ca.read_bytes())
        self.assertEqual((self.root / "etc/nsswitch.conf").read_text().splitlines()[-1], "hosts: files dns")
        self.assertIn("10001:10001", (self.root / "etc/passwd").read_text())
        entrypoint = self.root / "usr/local/bin/flaredb"
        self.assertTrue(entrypoint.is_symlink())
        self.assertEqual(os.readlink(entrypoint), str(self.binary))
        self.assertEqual(resolve_in_root(self.root, "/usr/local/bin/flaredb").read_bytes(), self.binary.read_bytes())

    @unittest.skipUnless(os.environ.get("FLAREDB_TEST_CONTAINER") == "1", "set FLAREDB_TEST_CONTAINER=1 for tiny native scratch runtime test")
    def test_actual_scratch_entrypoint_and_nonroot_directory_ownership(self):
        result = self.run_packaging()
        self.assertEqual(result.returncode, 0, result.stderr)
        writable = self.directory / "writable"
        writable.mkdir()
        for name in ("data", "config"):
            (self.root / name).rename(writable / name)
        # Use the exact production final stage, with a scratch-only fixture source
        # stage. No database or builder base-image compilation is involved.
        final_stage = (REPO / "Dockerfile").read_text().split("FROM scratch", 1)[1]
        (self.directory / "Dockerfile").write_text(
            "FROM scratch AS builder\nCOPY root/ /runtime-rootfs/\nCOPY writable/ /runtime-writable/\nFROM scratch" + final_stage
        )
        image = "localhost/flaredb-packaging-test:" + uuid.uuid4().hex
        container = None
        try:
            subprocess.run([str(REPO / "scripts/dev-build"), "podman", "build", "--pull=never", "-t", image, str(self.directory)], check=True)
            # Hide the host originals: actual runtime must use only packaged files.
            self.source.rename(self.directory / "hidden")
            for arguments in ([], ["--qualify"]):
                run = subprocess.run(["podman", "run", "--rm", "--network=none", image, *arguments], capture_output=True, text=True)
                self.assertEqual(run.returncode, 0, run.stderr)
                self.assertEqual(run.stdout, "42\n")
            container = subprocess.check_output(["podman", "create", image], text=True).strip()
            archive = self.directory / "export.tar"
            subprocess.run(["podman", "export", "-o", str(archive), container], check=True)
            with tarfile.open(archive) as files:
                for name in ("data", "config"):
                    member = files.getmember(name)
                    self.assertEqual((member.uid, member.gid, member.mode), (10001, 10001, 0o750))
                member = files.getmember("tmp")
                self.assertEqual((member.uid, member.gid, member.mode), (0, 0, 0o1777))
        finally:
            if container:
                subprocess.run(["podman", "rm", container], check=True)
            subprocess.run(["podman", "rmi", image], check=True)

    def test_absolute_directory_and_library_symlinks_are_preserved(self):
        actual = self.directory / "actual"
        actual.mkdir()
        (actual / "library.so.1").write_text("library fixture")
        (actual / "library.so").symlink_to(actual / "library.so.1")
        alias = self.directory / "alias"
        alias.symlink_to(actual, target_is_directory=True)
        self.root.mkdir()
        packaging.Rootfs(self.root).copy(alias / "library.so")
        packaged_alias = self.root / alias.relative_to("/")
        self.assertTrue(packaged_alias.is_symlink())
        self.assertEqual(os.readlink(packaged_alias), str(actual))
        packaged_library = resolve_in_root(self.root, alias) / "library.so"
        self.assertTrue(packaged_library.is_symlink())
        self.assertEqual(os.readlink(packaged_library), str(actual / "library.so.1"))
        self.assertEqual(resolve_in_root(self.root, alias / "library.so").read_text(), "library fixture")
        self.assertEqual((actual / "library.so.1").read_text(), "library fixture")

    def test_missing_direct_dependency_fails(self):
        (self.source / "libfixture_middle.so.1").unlink()
        result = self.run_packaging()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unresolved shared-library dependency", result.stderr)
        self.assertFalse(self.root.exists())

    def test_missing_transitive_dependency_fails(self):
        (self.source / "libfixture_leaf.so.1").unlink()
        result = self.run_packaging()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("libfixture_leaf.so", result.stderr)
        self.assertFalse(self.root.exists())

    def test_missing_interpreter_fails(self):
        data = self.binary.read_bytes()
        match = re.search(rb"/[^\x00]*ld-linux[^\x00]*", data)
        self.assertIsNotNone(match)
        self.binary.write_bytes(data.replace(match[0], b"/" + b"x" * (len(match[0]) - 1), 1))
        result = self.run_packaging()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing ELF interpreter", result.stderr)

    def test_wrong_target_architecture_fails(self):
        opposite = "arm64" if packaging.elf(self.binary) == "amd64" else "amd64"
        result = self.run_packaging("--target-arch", opposite)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ELF architecture mismatch", result.stderr)

    def test_wrong_dependency_architecture_fails(self):
        library = self.source / "libfixture_leaf.so.1"
        data = bytearray(library.read_bytes())
        # Keep a valid ELF64 but change e_machine to the other supported CPU.
        endian = "little" if data[5] == 1 else "big"
        other = 183 if packaging.elf(library) == "amd64" else 62
        data[18:20] = other.to_bytes(2, endian)
        library.write_bytes(data)
        result = self.run_packaging()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.root.exists())

    def test_empty_certificates_fail(self):
        self.ca.write_text("")
        result = self.run_packaging()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing or empty CA bundle", result.stderr)

    def test_nonempty_destination_fails(self):
        self.root.mkdir()
        marker = self.root / "keep"
        marker.write_text("existing data")
        result = self.run_packaging()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("destination must be empty", result.stderr)
        self.assertEqual(marker.read_text(), "existing data")


if __name__ == "__main__":
    unittest.main()
