#!/usr/bin/env python3
"""Write the licences of the crates that a package links on one target.

    scripts/third_party_notices.py <package> <target triple> <out file> [source dir]

A binary that is handed out has to carry the notices of what is inside it. This asks
cargo for the crates the build links (normal dependencies, as resolved for the target)
and copies each one's own licence files. It fails for a crate that ships none, unless
WITHOUT_FILE says where its notice comes from. Rust's standard library is not a crate
here: its notices are the toolchain's COPYRIGHT-library.html.
"""
import json
import pathlib
import re
import subprocess
import sys

LICENCE_FILE = re.compile(r"^(licen[cs]e|copying|notice|copyright|unlicense)([-_.].*)?$", re.I)

# crate -> the notice of a crate whose package has no licence file. Each names the
# licence we take it under; a wrong or outdated entry fails, so none goes stale.
WITHOUT_FILE: dict[str, str] = {}


def cargo(source: pathlib.Path, *args: str) -> str:
    # The library was built with --locked, so the lock file is right by now.
    return subprocess.run(["cargo", *args], cwd=source, check=True, stdout=subprocess.PIPE, encoding="utf-8").stdout


def linked(tree: str) -> set[tuple[str, str]]:
    """The name and version on each line of `cargo tree --prefix none -f {p}`."""
    crates = set()
    for line in tree.splitlines():
        match = re.match(r"(\S+) v(\S+)(?P<rest>.*)$", line)
        if match and "(proc-macro)" not in match["rest"]:
            crates.add((match[1], match[2]))
    return crates


def notices(packages: list[dict], crates: set[tuple[str, str]]) -> str:
    texts: dict[str, list[str]] = {}
    without = []
    for package in sorted(packages, key=lambda p: (p["name"], p["version"])):
        # A path package is ours.
        if (package["name"], package["version"]) not in crates or package["source"] is None:
            continue
        name = f'{package["name"]} {package["version"]} ({package["license"] or "see below"})'
        home = pathlib.Path(package["manifest_path"]).parent
        files = sorted(f for f in home.iterdir() if f.is_file() and LICENCE_FILE.match(f.name))
        if package.get("license_file") and (home / package["license_file"]) not in files:
            files.append(home / package["license_file"])
        own = WITHOUT_FILE.get(package["name"])
        if not files and own is None:
            without.append(name)
        if files and own is not None:
            raise SystemExit(f'{package["name"]} has a licence file now: take it out of WITHOUT_FILE')
        for text in [own] if own else [f.read_text(encoding="utf-8", errors="replace") for f in files]:
            texts.setdefault("\n".join(line.rstrip() for line in text.strip().splitlines()), []).append(name)
    if without:
        raise SystemExit("no licence file in the package of:\n  " + "\n  ".join(without))
    if not texts:
        raise SystemExit("found no third-party crates; the script is broken")
    parts = [
        "libfelix links these third-party crates. Each licence below follows the crates it\n"
        "covers. Rust's standard library is linked too: see COPYRIGHT-rust-library.html."
    ]
    for text, names in texts.items():
        parts.append("\n".join(dict.fromkeys(names)) + "\n\n" + text)
    return ("\n\n" + "=" * 80 + "\n\n").join(parts) + "\n"


def main() -> int:
    if len(sys.argv) not in (4, 5):
        print(__doc__, file=sys.stderr)
        return 2
    package, target, out = sys.argv[1:4]
    source = pathlib.Path(sys.argv[4] if len(sys.argv) == 5 else pathlib.Path(__file__).resolve().parent.parent)
    tree = cargo(source, "tree", "-p", package, "--target", target, "-e", "normal", "--prefix", "none", "-f", "{p}")
    metadata = json.loads(cargo(source, "metadata", "--format-version", "1"))
    crates = linked(tree)
    pathlib.Path(out).write_text(notices(metadata["packages"], crates), encoding="utf-8", newline="\n")
    print(f"{out}: the licences of {len(crates)} crates")
    return 0


if __name__ == "__main__":
    sys.exit(main())
