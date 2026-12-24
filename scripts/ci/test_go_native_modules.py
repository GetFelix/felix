#!/usr/bin/env python3
"""Tests for go_native_modules.py and third_party_notices.py."""

import contextlib
import hashlib
import io
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(SCRIPTS))
import go_native_modules as gen  # noqa: E402
import third_party_notices as notices  # noqa: E402

STATIC = {
    "linux": "-lgcc_s -lutil -lc",
    "osx": "-framework Security -liconv -lSystem -lm",
}


def archive(directory: Path, rid: str, **changes: bytes) -> Path:
    system = rid.split("-")[0]
    files = {"LICENSE": b"Apache", "include/felix.h": b"header"}
    if system == "win":
        files |= {"lib/felix.dll": b"dll", "lib/felix.lib": b"static", "LINKING.txt": b"cl /MD app.c"}
    else:
        files["lib/libfelix.a"] = b"static " + rid.encode()
        files["lib/libfelix.so"] = b"\0GLIBC_2.9\0GLIBC_2.38\0GLIBC_2.4\0"
        files["LINKING.txt"] = (
            "Shared:\n  cc -I include app.c -L lib -lfelix\n\nStatic:\n"
            f"  cc -I include app.c lib/libfelix.a {STATIC[system]}\n"
        ).encode()
    files |= {name.replace("__", "."): content for name, content in changes.items()}
    top = f"libfelix-v1.2.3-{rid}"
    path = directory / (top + (".zip" if system == "win" else ".tar.gz"))
    if system == "win":
        with zipfile.ZipFile(path, "w") as out:
            for name, content in files.items():
                out.writestr(f"{top}/{name}", content)
    else:
        with tarfile.open(path, "w:gz") as out:
            for name, content in files.items():
                info = tarfile.TarInfo(f"{top}/{name}")
                info.size = len(content)
                out.addfile(info, io.BytesIO(content))
    path.with_name(path.name + ".sha256").write_text(f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n")
    return path


class Modules(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name)
        self.notices = self.dir / "notices"
        self.notices.mkdir()
        for name in [*("_".join(p) + ".txt" for p in gen.PLATFORMS.values()), "COPYRIGHT-rust-library.html"]:
            (self.notices / name).write_text(f"notices for {name}")

    def module(self, rid: str) -> str:
        return gen.module(rid, archive(self.dir, rid), self.notices)["native.go"].decode()

    def test_each_platform_has_a_module_with_only_its_library(self):
        (self.dir / "in").mkdir()
        for rid in gen.PLATFORMS:
            archive(self.dir / "in", rid)
        with contextlib.redirect_stdout(io.StringIO()):
            gen.main(self.dir / "in", self.notices, self.dir / "out")
        common = {
            "go.mod", "native.go", "SHA256SUMS", "LICENSE", "THIRD_PARTY_NOTICES.txt", "COPYRIGHT-rust-library.html"
        }
        for goos, goarch in gen.PLATFORMS.values():
            module = self.dir / "out" / f"{goos}_{goarch}"
            library = "felix.dll" if goos == "windows" else "libfelix.a"
            self.assertEqual({p.name for p in module.iterdir()}, common | {library})
            self.assertIn(f"module {gen.REPO}/{goos}_{goarch}\n", (module / "go.mod").read_text())
            self.assertIn(f"//go:build {goos} && {goarch}\n", (module / "native.go").read_text())
            self.assertIn(f"{goos}_{goarch}", (module / "THIRD_PARTY_NOTICES.txt").read_text())
            sums = subprocess.run(["shasum", "-a", "256", "-c", "SHA256SUMS"], cwd=module, capture_output=True)
            self.assertEqual(sums.returncode, 0, sums.stderr)

    def test_the_library_is_linked_as_the_archive_says(self):
        linux = self.module("linux-x64")
        self.assertIn("#cgo LDFLAGS: ${SRCDIR}/libfelix.a -lgcc_s -lutil -lc\n", linux)
        self.assertIn("__GLIBC_PREREQ(2, 38)", linux)
        mac = self.module("osx-arm64")
        self.assertIn("#cgo LDFLAGS: ${SRCDIR}/libfelix.a -framework Security -liconv -lm\n", mac)
        self.assertNotIn("GLIBC", mac)
        windows = self.module("win-arm64")
        self.assertIn("#cgo LDFLAGS: ${SRCDIR}/felix.dll\n", windows)

    def test_what_is_missing_or_changed_is_refused(self):
        path = archive(self.dir, "linux-x64", LINKING__txt=b"  cc -I include app.c lib/libfelix.a -Wl,-x\n")
        with self.assertRaisesRegex(SystemExit, "how to link"):
            gen.module("linux-x64", path, self.notices)
        path.write_bytes(path.read_bytes() + b"x")
        with self.assertRaisesRegex(SystemExit, "does not match"):
            gen.module("linux-x64", path, self.notices)
        with mock.patch.object(gen, "MAX_BYTES", 10):
            with self.assertRaisesRegex(SystemExit, r"libfelix\.a for linux-x64 is 16 bytes, over the limit of 10"):
                gen.module("linux-x64", archive(self.dir, "linux-x64"), self.notices)
        with self.assertRaisesRegex(SystemExit, "expected one archive for linux-arm64"):
            path = archive(self.dir, "linux-x64")
            gen.main(self.dir, self.notices, self.dir / "out")


class Notices(unittest.TestCase):
    def package(self, name: str, source: str | None = "registry", **files: str) -> dict:
        home = Path(self.temp.name) / name
        home.mkdir()
        for file, text in files.items():
            (home / file.replace("__", "-")).write_text(text)
        return {
            "name": name, "version": "1.0.0", "license": "MIT", "license_file": None,
            "source": source, "manifest_path": str(home / "Cargo.toml"),
        }

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def test_a_shared_licence_is_printed_once_and_our_own_crates_are_left_out(self):
        packages = [
            self.package("one", LICENSE__MIT="same text\n"),
            self.package("two", COPYING="same text"),
            self.package("felix-client", source=None),
            self.package("not-linked", LICENSE="other"),
        ]
        linked = {("one", "1.0.0"), ("two", "1.0.0"), ("felix-client", "1.0.0")}
        text = notices.notices(packages, linked)
        self.assertEqual(text.count("same text"), 1)
        self.assertIn("one 1.0.0 (MIT)\ntwo 1.0.0 (MIT)\n", text)
        self.assertNotIn("other", text)
        self.assertNotIn("felix-client", text)

    def test_a_crate_without_a_licence_file_fails(self):
        with self.assertRaisesRegex(SystemExit, "bare 1.0.0"):
            notices.notices([self.package("bare")], {("bare", "1.0.0")})

    def test_the_tree_names_each_linked_crate(self):
        tree = "felix-capi v0.9.0 (/src)\nbytes v1.2.0\nserde_derive v1.0.0 (proc-macro)\nbytes v1.2.0 (*)\n"
        self.assertEqual(notices.linked(tree), {("felix-capi", "0.9.0"), ("bytes", "1.2.0")})


if __name__ == "__main__":
    unittest.main()
