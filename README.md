# game-place — flagship distributed mesh backend for CE Place

A real, distributed, scalable backend for **CE Place**, an r/place-style shared pixel canvas, built
to **demonstrate that CE is a global supercomputer** — not one shallow server. The canvas is
**sharded across the mesh**: it is split into tiles, each tile is rendezvous-hashed to a different
node that hosts it **authoritatively** (per-pixel write ordering + per-identity cooldown — the
things a CRDT provably cannot enforce), tiles **replicate** to content-addressed blobs for failover,
many tiles run **concurrently** across the mesh, clients write to the **lowest-latency** tile owner,
and the canvas + per-painter credits are **sealed against the PoW chain** so the result is
tamper-proof and verifiable by a stranger.

It is a CE **mesh app**: it talks to the world only through the local CE node's libp2p mesh
(`ce-rs` -> `CeClient::local()` -> `http://127.0.0.1:8844`), never a central server. The frontend
(`web/demos/place/`) talks to the backend **only** over the same-origin node bridge
(`window.__ceNode` or `/ce`) via `/mesh/publish`, `/mesh/subscribe`, and the
`/mesh/messages/stream` SSE — it never contacts `ce-net.com`, `/db`, `/rt`, or any remote origin
(the page's CSP `connect-src 'self'` enforces this). The old version cheated through a central HTTP
`/db` + `/rt`; that is gone.

## What each CE capability buys, and where it is wired

| Showcase | Where (module / fn) | SDK call(s) | What a live multi-node mesh shows |
|---|---|---|---|
| **DISTRIBUTION** — the canvas is sharded; each tile's authority runs on *another* node | `shard::tile_owner` (rendezvous hash on tile id) + `director::{tile_owner_node, choose_host, deploy_tile_cell}`; CLI `game-place place` | `atlas`, `netgraph`, `mesh_deploy` | `place --tile 2,3` selects a host and deploys `game-place host --tile 2,3` there; that tile's truth now runs on that box. Different tiles land on different nodes — one logical canvas hosted by the whole mesh. |
| **CONCURRENCY** — many independent tile cells at once | `shard::tile_owner` + one process can host many `--tile`s | `atlas` | Tiles spread evenly across the mesh with no coordinator; removing a node only moves *its* `~1/N` tiles (HRW), so the canvas scales horizontally. Tests assert even spread and minimal churn on node removal. |
| **CONSENSUS** — per-pixel ordering + per-identity cooldown (the un-CRDT-able part) | `canvas::Tile::paint` (single authoritative writer per shard): monotonic `seq` per accepted paint, per-identity cooldown vs. the authoritative clock | (authority is the tile-owner host; identity is `AppMessage.from`) | Two clients racing the same cell resolve to one deterministic winner (highest `seq`); a client cannot beat its cooldown by firing two writes — the single authority serializes every write to the tile. A last-write-wins CRDT would accept both. |
| **CONSENSUS** — tamper-proof canvas + contribution credits on-chain | `consensus::{CanvasCommit, Seal}` + `director::seal_canvas` | `put_object`, `beacon`, `publish` | Every ~30s the host seals the canonical canvas + per-painter contribution totals: their content-id is bound to the PoW tip (height+hash). Anyone re-fetches by CID and re-checks the chain; a host that flips one pixel or inflates one credit produces a different CID and breaks the published commitment. |
| **REPLICATION** — periodic authoritative tile snapshot for failover | `snapshot::TileSnapshot` + `director::{replicate_snapshot, restore_snapshot}`; `adopt_latest_snapshot` on startup | `put_object`, `get_object`, `advertise_service`, `publish` | Every ~5s the owner `put_object`s a faithful tile snapshot (pixels, write counter, **and cooldown clocks** so a re-host cannot reset everyone's cooldown), advertises the holder, and announces the fresh CID. A new owner adopts the latest CID on startup and resumes with bounded loss. Content-addressed = every holder is a CDN edge. |
| **LATENCY** — write to the *nearest* tile owner; atlas-guided placement | `shard::{best_host, nearest_owner}` + `director::nearest_tile_owner` | `atlas`, `netgraph`, `find_service` | Among capable hosts the closest (by measured RTT) wins placement; a client renders/writes via the nearest live owner of each tile. SSE push (`/mesh/messages/stream`), never polling. |
| **AUTH** — painters are CE NodeIds | `room::apply_client_msg` / `wire` | (pubsub `AppMessage.from`) | The node delivers the authenticated sender NodeId with every paint; the wire payload never carries a painter id, so a client cannot paint as another or dodge its own cooldown. The painter's hue is derived from the NodeId. No central auth server. |
| **ECONOMY** — pay the hosting node per paint | `director::{open_hosting_channel, sign_paint_receipt}` | `channel_open`, `sign_receipt` | A client opens a payment channel to a tile's host and signs an incremental receipt per accepted paint — the marketplace angle that makes hosting a tile a paid service. (Wired in the director; the frontend does not yet drive it — see Deferred.) |
| **REALTIME** — SSE push, not polling | `run_tile` ingest loop; frontend `/mesh/messages/stream` | `messages_stream`, `subscribe`, `publish` | Paints and tile snapshots flow over gossipsub via the node's SSE stream. |

## Architecture

```
  browsers (web/demos/place)                 tile cells (game-place, one per shard, on chosen nodes)
  ──────────────────────────                 ──────────────────────────────────────────────────────
  same-origin node bridge                    ce-rs -> CeClient::local()  (= the libp2p mesh)
   for each tile (tx,ty):
     │ publish ce-game/place/t<tx>_<ty>/in ─▶ subscribe(/in): authenticated paint intents
     │   {t:"paint", x,y,color}  (local        run authoritative Tile @ N Hz (single writer):
     │   tile coords; id = your NodeId)          per-pixel seq order + per-identity cooldown
     │◀── subscribe …/state ────────────────── publish(/state): TileState when the tile changes
     │◀── subscribe …/seal ──────────────────── publish(/seal): chain-sealed canvas commit (~30s)
     │                                          put_object(...): TileSnapshot every ~5s  (replication)
     │                                          advertise_service(…): discovery for clients + standbys
```

A tile is identified by `(tx, ty)`. Each owning backend instance holds a disjoint topic set
(`ce-game/place/t<tx>_<ty>/{in,state,seal,snap}`), so many tiles / many backend processes host one
logical canvas with no shared write state — the horizontal-scale substrate. **Rendezvous hashing**
decides which node owns a tile (coordinator-free, stable). **Placement** decides which node a tile
cell is deployed on. The whole canvas is `tiles_per_side * TILE` cells; the frontend uses an 8×8
grid of 16-cell tiles (128×128).

## Crate layout

| Module | Role | Tested |
|---|---|---|
| `src/canvas.rs` | **Consensus core**: the authoritative single-writer `Tile` — per-pixel monotonic write ordering, per-identity cooldown vs. an authoritative clock, palette/bounds checks. Pure. | unit |
| `src/shard.rs` | **Distribution/concurrency/latency**: rendezvous-hash tile ownership, latency-first host scoring, nearest-owner client pick, tile↔cell mapping, shard names. Pure. | unit |
| `src/wire.rs` | JSON wire types (`ClientMsg`, `TileState`) + round-trips. | unit |
| `src/room.rs` | Glue: authenticated mesh msg -> tile paint; tile -> wire snapshot; topic names; NodeId->hue. | unit |
| `src/snapshot.rs` | **Replication**: faithful `TileSnapshot` capture/restore (incl. cooldown clocks); deterministic so failover is seamless and cooldown-proof. Pure. | unit |
| `src/consensus.rs` | **Chain consensus**: canonical `CanvasCommit` (pixels + contribution credits) + chain-anchored `Seal` (CID bound to PoW beacon), tamper-detection. Pure. | unit |
| `src/director.rs` | The thin mesh-I/O layer wiring the pure modules to real `ce-rs` calls (`atlas`/`netgraph`/`mesh_deploy`/`put_object`/`beacon`/`publish`/`find_service`/`channel_open`/`sign_receipt`). | topic-helper unit |
| `src/lib.rs` | The authoritative loop `run_tile` (ingest paints, tick the clock, broadcast, replicate, seal), discovery, snapshot adoption. | unit |
| `src/main.rs` | Binary: `host`, `place`, `owner`, `nearest` subcommands. | — |

The deterministic cores (the authoritative paint logic with ordering + cooldown, rendezvous-hash
sharding, snapshot capture/restore-determinism incl. cooldown survival, canonical commit +
chain-seal tamper detection) are **really implemented and unit-tested** (43 tests). The mesh-I/O in
`director` and `run_tile` is real `ce-rs` against the local node; its end-to-end multi-node behavior
(a tile cell actually placed on a second box, a client writing to the nearest owner, a standby
adopting a tile snapshot after the owner vanishes, the canvas seal verified by a stranger across the
mesh) **requires a running multi-node mesh to observe** — the code paths exist and are exercised, but
the cross-node demo needs two nodes.

## Running

```bash
ce start                                         # the local CE node (the mesh) must be up
game-place host --tile 0,0                        # host one tile here (authoritative single writer)
game-place host --tile 0,0 --tile 1,0 --hz 20     # two shards from one process, faster clock
game-place place --tile 2,3 --image ce-net/game-place:latest   # atlas-guided: deploy the cell on the best host
game-place owner --tile 2,3                        # which node rendezvous-hash assigns this tile to
game-place nearest --tile 2,3                      # the nearest live owner of this tile (client view)
```

To host the whole 8×8 canvas across a mesh, run `game-place place --tile tx,ty` for each tile (each
lands on its rendezvous-hash owner / the lowest-latency capable host), or host a slice locally with
repeated `--tile` flags.

## Testing

Built and tested on Hetzner (the dev laptop disk is tiny — never `cargo` locally):

```bash
cd ~/ce-net && tools/remote-test.sh game-place --clippy
```

## Deferred (documented, not faked)

- **Frontend-driven payment channels**: `director::open_hosting_channel` / `sign_paint_receipt` wire
  the per-paint hosting fee (`channel_open` / `sign_receipt`) on the backend, but the browser
  frontend does not yet open a channel or sign receipts as it paints. Driving the economy from the
  client (or from the deploy `bid`) is the clean follow-up; the `place` path already routes a funded
  `bid` through `mesh_deploy`.
- **Explicit multi-node pinning (`ce-pin`)**: replication uses `put_object` + holder
  `advertise_service` + a CID announcement on the tile's `/snap` topic, so any node that fetches a
  snapshot caches it and a standby can discover and restore the freshest one. A *directed* "pin this
  CID on N named nodes" API is not yet in the `ce-rs` SDK; when it lands,
  `director::replicate_snapshot` is the one place to add the explicit pin call.
- **Cross-shard atomic ops**: each tile is an independent authority, so a single paint is always
  within one shard (atomic). There is no operation that must span tiles; if one were added (e.g. a
  multi-tile stamp), it would need a small two-phase protocol across the owning hosts.
- **Capability-gated tiles**: `place` accepts a `--grant` CE capability token for the deploy; gating
  *who may paint* a tile behind `ce-cap` is the next hardening step.
