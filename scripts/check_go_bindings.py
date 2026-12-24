#!/usr/bin/env python3
"""Fail if a function exported by felix.h is not called from Go in sdks/go.

The Go SDK claims parity with the C ABI, so a new export must be bound, or listed in
ALLOWLIST with the reason it is not. Go calls an export itself or through a felixgo_
function of the C bridge, and a bridge function that Go never calls binds nothing.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
HEADER = ROOT / "crates/sdk/felix-capi/include/felix.h"
NATIVE = ROOT / "sdks/go/internal/native"

# export -> why the Go SDK does not bind it.
ALLOWLIST = {
    "felix_client_connect": "Connect uses felix_client_connect_with, which takes the same arguments and the options",
    "felix_client_subscribe_sharded": "Subscribe uses felix_client_subscribe_sharded_from, which with no offsets is the same call",
    "felix_client_resubscribe_sharded": "ResumeFrom uses felix_client_subscribe_sharded_from, which also keeps the place of a shard that delivered nothing",
    "felix_sharded_positions": "Positions counts from felix_sharded_resume_offsets, which also lists a shard that delivered nothing, and moves past records reported as missed",
    "felix_subscription_stream_deleted": "Error.EndReason comes from felix_subscription_close_reason, which says the same and more",
}

EXPORT = re.compile(r"^[A-Za-z][\w \*]*?\b(felix_\w+)\(", re.M)
BRIDGE = re.compile(r"^[A-Za-z][\w \*]*?\b(\w+)\([^;{]*\)\s*\{(.*?)^\}", re.M | re.S)
COMMENT = re.compile(r"/\*.*?\*/|//[^\n]*", re.S)


def exports(text: str) -> set[str]:
    # Declarations start at column 0 and are not typedefs; comments never match.
    return {m.group(1) for m in EXPORT.finditer(text) if not m.group(0).startswith("typedef")}


def called(go: str, bridge: str) -> set[str]:
    """The names that Go code reaches, following the calls inside the bridge."""
    # The /* */ alternative must not see Go, where a string or a path can hold it.
    reached = set(re.findall(r"\bC\.(\w+)", re.sub(r"//[^\n]*", "", go)))
    bodies = {name: set(re.findall(r"\w+", body)) for name, body in BRIDGE.findall(COMMENT.sub("", bridge))}
    waiting = [name for name in reached if name in bodies]
    while waiting:
        new = bodies[waiting.pop()] - reached
        reached |= new
        waiting += [name for name in new if name in bodies]
    return reached


def main() -> int:
    exported = exports(HEADER.read_text())
    if not exported:
        print("no exports found in felix.h; the check is broken", file=sys.stderr)
        return 2
    go = "\n".join(p.read_text() for p in sorted(NATIVE.glob("*.go")))
    bridge = "\n".join(p.read_text() for p in sorted(NATIVE.glob("*.c")) if not p.name.startswith("fake"))
    bound = exported & called(go, bridge)
    missing = sorted(exported - bound - ALLOWLIST.keys())
    stale = sorted(name for name in ALLOWLIST if name not in exported or name in bound)
    for name in missing:
        print(f"felix.h exports {name}, which sdks/go does not call (bind it, or allowlist it with a reason)")
    for name in stale:
        print(f"ALLOWLIST lists {name}, which is no longer an unbound export; remove it")
    if missing or stale:
        return 1
    print(f"{len(exported)} exports: {len(bound)} bound, {len(ALLOWLIST)} allowlisted")
    return 0


if __name__ == "__main__":
    sys.exit(main())
