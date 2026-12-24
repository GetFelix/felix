#!/usr/bin/env python3
"""Verify every version field agrees, and matches the tag being released.

A tag and a version that disagree ship artifacts labelled with neither, and
nothing else notices: the archive is named from the tag, each crate is built
from its own manifest, and both succeed. The wheel, the npm package and the
Helm chart each carry a version of their own, so bumping the workspace is not
enough -- which is the same shape as the lockfiles that sat at 0.4.0-preview
through two releases because nothing looked.

Run with a tag to check a release (`v0.5.0`), or with no argument to check only
that the files agree with each other, which is what a pull request wants.

With a tag it also checks the image tags the docs tell readers to pull. Those
name the newest release, not the tree, because between releases `main` carries
a version that has no images yet. Checking them when a release is tagged is
what keeps them from going stale. A prerelease tag skips that check: the docs
pin stable releases only.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

#: Every file carrying a version that must track the release, and how to read
#: it. The Helm chart's own `version` is deliberately absent: it versions the
#: chart, not the app, and moves on its own schedule.
SOURCES: list[tuple[str, str]] = [
    ("Cargo.toml", "cargo"),
    ("crates/sdk/felix-python/Cargo.toml", "cargo"),
    ("crates/sdk/felix-typescript/Cargo.toml", "cargo"),
    ("crates/sdk/felix-typescript/package.json", "npm"),
    ("deploy/helm/felix/Chart.yaml", "chart"),
    ("sdks/go/internal/native/version.go", "go"),
    ("sdks/go/go.mod", "gomod"),
]


def read(path: str, kind: str) -> str | None:
    text = (REPO / path).read_text()
    if kind == "cargo":
        # The first `version = "..."` is the package's own; dependency versions
        # follow it and are not what this checks.
        match = re.search(r'^version\s*=\s*"([^"]+)"', text, re.M)
    elif kind == "npm":
        return json.loads(text).get("version")
    elif kind == "go":
        match = re.search(r'^const Version = "([^"]+)"', text, re.M)
    elif kind == "gomod":
        # The six modules that hold libfelix, released with the SDK.
        native = re.findall(r"github\.com/GetFelix/felix-go-native/\w+ v(\S+)$", text, re.M)
        return " and ".join(sorted(set(native))) if len(native) == 6 else None
    else:
        match = re.search(r'^appVersion:\s*"?([^"\s]+)"?', text, re.M)
    return match.group(1) if match else None


#: Where the docs pin a released image, as `ghcr.io/getfelix/<image>:<version>`
#: (or `ghcr.io/gabloe/...` for 0.6.0-preview and earlier). Only the images
#: this repo releases: felix-gateway and the other projects built on Felix
#: publish under the same org with versions of their own.
#: compose.yaml pins its default as `${FELIX_VERSION:-<version>}`; CI runs it
#: from the images it builds, so bumping it in the release PR is safe.
DOC_ROOTS = [
    "docs",
    "docs-site/src/content/docs",
    "crates/tools/felixctl/README.md",
    "compose.yaml",
    "demos/failover/compose.yaml",
]
IMAGE_PIN = re.compile(
    r"ghcr\.io/(?:getfelix|gabloe)/(?:felix-broker|felix-controlplane|felixctl)"
    r":(?:\$\{FELIX_VERSION:-)?(\d[0-9A-Za-z.+-]*)"
)


def stale_doc_pins(expected: str) -> list[str]:
    stale = []
    for root in DOC_ROOTS:
        base = REPO / root
        files = [base] if base.is_file() else sorted(base.rglob("*.md*"))
        for path in files:
            for number, line in enumerate(path.read_text().splitlines(), 1):
                for match in IMAGE_PIN.finditer(line):
                    if match.group(1) != expected:
                        stale.append(f"{path.relative_to(REPO)}:{number}: {match.group(0)}")
    return stale


#: The failover demo sets its image tag once, in an env file next to its
#: compose file, so the compose file itself carries no version to go stale.
FAILOVER_ENV = "demos/failover/.env"


def stale_failover_env(expected: str) -> list[str]:
    for number, line in enumerate((REPO / FAILOVER_ENV).read_text().splitlines(), 1):
        match = re.match(r"FELIX_VERSION=(\S+)", line)
        if match:
            if match.group(1) == expected:
                return []
            return [f"{FAILOVER_ENV}:{number}: FELIX_VERSION={match.group(1)}"]
    return [f"{FAILOVER_ENV}: no FELIX_VERSION line"]


def main() -> int:
    tag = sys.argv[1] if len(sys.argv) > 1 else None
    expected = tag[1:] if tag and tag.startswith("v") else tag

    found: dict[str, str | None] = {path: read(path, kind) for path, kind in SOURCES}
    missing = [path for path, version in found.items() if version is None]
    for path in missing:
        print(f"FAIL {path}: no version found where one was expected")

    versions = {version for version in found.values() if version is not None}
    disagree = len(versions) > 1
    if disagree:
        print("FAIL the version fields do not agree:")
        for path, version in found.items():
            print(f"       {version}  {path}")

    mismatched = expected is not None and versions != {expected}
    if mismatched:
        print(f"FAIL tag {tag} does not match the versions in the tree:")
        for path, version in found.items():
            marker = " " if version == expected else "<-"
            print(f"     {marker} {version}  {path}")

    # The docs recommend the newest stable release only, so a prerelease tag
    # leaves their pins alone.
    prerelease = expected is not None and "-" in expected
    stale = []
    if expected is not None and not prerelease:
        stale = stale_doc_pins(expected) + stale_failover_env(expected)
    if stale:
        print(f"FAIL the docs pin images other than {expected}:")
        for pin in stale:
            print(f"       {pin}")

    if missing or disagree or mismatched:
        print("\nBump every file above, then run `task lock:refresh`.")
        return 1
    if stale:
        return 1

    agreed = versions.pop()
    print(f"{len(SOURCES)} version field(s) checked, all at {agreed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
