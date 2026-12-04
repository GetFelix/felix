---
title: "felix-blocks"
description: "A voxel building game in the browser built on Felix: the world is one cache key per chunk, edited concurrently with conditional writes and watched live by every player."
---

[felix-blocks](https://github.com/GetFelix/felix-blocks) is a voxel building
game for the browser. You walk around a world generated from a seed, dig blocks
out and place new ones, alone or with friends, and everyone in the same world
sees each change as it lands. There is no game server. The browsers write the
world, and Felix stores it, orders the writes and tells everyone what changed.

It is early. You can walk around a generated world in first person, dig and
place blocks, and keep the world in Felix or in your browser. Players do not see
each other yet. To try it, [download the latest
release](https://github.com/GetFelix/felix-blocks/releases/latest), unpack the
web build and run this in its folder:

```bash
python3 -m http.server 8000 --bind 127.0.0.1
```

Then open `http://localhost:8000/play.html?offline=mine`. That plays in your
browser with no Felix. The [README](https://github.com/GetFelix/felix-blocks#readme)
has the download commands and checksums.

The images below are the style frame, and the sections after them describe how
the game is built to work.

| Day | Night |
|---|---|
| ![felix-blocks style frame by day: a first-person view across a meadow to a wooden house with a red roof, two other players with name tags, a lake and a mountain behind](/built-on-felix/blocks-day.webp?v=1) | ![The same view at night under a moon, with lit windows, torches by the door and lanterns along the path](/built-on-felix/blocks-night.webp?v=1) |

## How it uses Felix

A world is split into chunks of 16 × 16 × 16 blocks. Every client generates the
terrain from the world's seed, so a chunk nobody has touched is not stored
anywhere. A chunk someone changed is one key in the world's log-backed
[cache](/features/cache/), holding its difference from the generated terrain.

| Resource | Kind | What it holds |
|---|---|---|
| The world's chunk cache | Log-backed cache, one shard | One key per edited chunk, holding that chunk's edits |
| The presence stream | In-memory stream | Player positions, ten times a second while they move |
| The online list | Cache with a TTL | One entry per connected player, refreshed every 10 seconds |

Placing a block is a [conditional write](/features/cache/#9-conditional-writes)
on the chunk's key. The client holds each chunk's value and the version it last
saw, and every 100 ms writes its pending changes with `cache_put_if` at that
version. If another player wrote the chunk first, the write is refused, the
client takes the newer value from its watch, puts its own changes on top and
tries again. Two players digging in the same chunk at the same moment both keep
their blocks.

Every client [watches](/features/cache/#7-keyed-watch) the world's cache. A
retained watch delivers every edited chunk on join and then each change as it
lands, so a player sees the world as it is the moment they arrive. Compaction
keeps the cache at each chunk's current value, so a world that has seen a
million edits stores only what is built now.

Positions go on the in-memory stream, where a lost one is replaced 100 ms later.
Who is online is the TTL cache: an entry that stops being refreshed expires and
every watcher sees the player leave.

```mermaid
flowchart LR
  P["Player browsers"] -- "WebSocket" --> G["felix-gateway"]
  V["Visitor browser<br/>read only"] -- "WebSocket" --> G
  G -- "conditional chunk writes" --> C[("chunk cache<br/>log-backed")]
  C -- "retained watch" --> G
  G -- "positions" --> S[("presence<br/>in-memory")]
  T["blocks-tool"] -- "worlds and grants" --> CP["Control plane"]
```

Who may change a world is decided by Felix [RBAC](/security/authentication/). A world
has builders, who may write its cache, and visitors, who may only read and watch
it, so a visitor's browser cannot change a world whatever it sends. A single
player world is a world with one builder, and opening it to a friend is a grant.

Browsers reach Felix through [felix-gateway](/clients/browsers/). The gateway
relays cache puts, gets, deletes, watches and conditional writes, which shipped
in [felix-gateway 0.8.0](https://github.com/GetFelix/felix-gateway/releases/tag/v0.8.0)
and which shared editing builds on. A gateway watch covers the whole cache from the start,
so a client watches the whole world and downloads it again on reconnect. A watch
carries no entry versions, so a client reads a chunk before writing it
conditionally.

## What it demonstrates

- Concurrent edits resolve cleanly. The second write to a chunk is refused and rebased, never applied over the first.
- You see the world as soon as you join. One retained watch gives every edited chunk, then live changes.
- Storage holds only what was built. Untouched terrain costs nothing, and compaction keeps the world at its current blocks.
- Solo and shared worlds are the same thing. Sharing a world is a grant, with no export or copy.
- Felix enforces permissions, so the browser cannot bypass them.

## More

- [README](https://github.com/GetFelix/felix-blocks#readme)
- [Design](https://github.com/GetFelix/felix-blocks/blob/main/docs/design.md): the data model, the Felix mapping, the gaps and the build order
- [Art direction](https://github.com/GetFelix/felix-blocks/blob/main/docs/art.md): day and night, the asset packs and the style frame
