//! game-place — an authoritative, distributed mesh backend for **CE Place**, an r/place-style
//! shared pixel canvas **sharded across the mesh**.
//!
//! ## How the canvas becomes a global supercomputer
//!
//! The canvas is a grid of `TILE x TILE` tiles. Each tile is a **shard**, rendezvous-hashed to an
//! owner node ([`shard::tile_owner`]). The owner runs [`run_tile`] — the authoritative
//! **single writer** for that shard:
//!
//! 1. subscribes to the tile's input topic `ce-game/place/<tile>/in` and receives paint intents as
//!    authenticated mesh pubsub messages (each carries the verified painter NodeId);
//! 2. enforces, deterministically, **per-pixel write ordering** (a monotonic seq per accepted paint)
//!    and **per-identity cooldown** — the two guarantees a CRDT provably cannot give: the single
//!    authority can't be raced into a double-paint or a cooldown bypass;
//! 3. broadcasts an authoritative [`wire::TileState`] on `ce-game/place/<tile>/state` whenever the
//!    tile changes;
//! 4. **replicates** the tile to a content-addressed object every few seconds (failover), and
//! 5. periodically **seals** a canonical canvas commit against the PoW chain (tamper-proof canvas +
//!    contribution credits).
//!
//! Because each tile owns a disjoint topic set, many tiles / many backend processes host one logical
//! canvas across the whole mesh with no shared write state — the horizontal-scale substrate. A
//! client writes to the tile owner **nearest** it (latency), discovered via the DHT service record.
//!
//! The library half (`canvas`, `shard`, `wire`, `room`, `snapshot`, `consensus`) is pure and fully
//! unit-tested; this module adds the thin mesh I/O loop the binary drives.

pub mod canvas;
pub mod consensus;
pub mod director;
pub mod room;
pub mod shard;
pub mod snapshot;
pub mod wire;

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use ce_rs::CeClient;

pub use canvas::{Tile, TILE};
pub use room::topics;
pub use shard::TileId;

/// Default per-identity paint cooldown in milliseconds. The authoritative clock (not wall-clock)
/// measures it, so it is reproducible across hosts and survives failover.
pub const DEFAULT_COOLDOWN_MS: u64 = 4000;

/// Configuration for hosting one tile's authoritative cell.
#[derive(Debug, Clone)]
pub struct TileConfig {
    /// Which tile this cell owns.
    pub tile: TileId,
    /// Authoritative tick rate (Hz) — drives the clock that drains cooldowns and paces broadcasts.
    pub hz: u32,
    /// Per-identity paint cooldown (ms).
    pub cooldown_ms: u64,
    /// How often (ticks) to re-advertise the tile service in the DHT.
    pub advertise_every: u64,
    /// **Replication:** how often (ticks) to snapshot the tile to a content-addressed object. `0`
    /// disables. At 10 Hz, `50` is ~5s.
    pub snapshot_every: u64,
    /// **Consensus:** how often (ticks) to seal the canvas commit against the chain. `0` disables.
    /// At 10 Hz, `300` is ~30s.
    pub seal_every: u64,
    /// How long (ms) a painter is considered "live" after its last message, for the painter count.
    pub liveness_ms: u64,
}

impl Default for TileConfig {
    fn default() -> Self {
        TileConfig {
            tile: TileId::new(0, 0),
            hz: 10,
            cooldown_ms: DEFAULT_COOLDOWN_MS,
            advertise_every: 50,
            snapshot_every: 50,
            seal_every: 300,
            liveness_ms: 8000,
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Host a tile's authoritative cell until `shutdown` resolves.
///
/// The real single-writer loop: subscribe to the tile's input topic, advertise the tile for
/// discovery, drain the node's inbound stream applying each authenticated paint to the [`Tile`] (the
/// only place per-pixel ordering and per-identity cooldown are decided), broadcast a fresh snapshot
/// when the tile changes, and on timers replicate + seal. The stream is reconnected with backoff and
/// I/O failures are logged but never crash the loop — a transient mesh hiccup must not drop a tile.
pub async fn run_tile(
    ce: &CeClient,
    cfg: TileConfig,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<()> {
    use futures_util::StreamExt as _;

    let host_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "local".to_string());
    let in_topic = topics::input(cfg.tile);
    let state_topic = topics::state(cfg.tile);
    let service = topics::service(cfg.tile);

    ce.subscribe(&in_topic).await?;
    if let Err(e) = ce.advertise_service(&service).await {
        tracing::warn!(error = %e, "initial advertise_service failed (continuing)");
    }

    let hz = cfg.hz.max(1);
    let dt_ms = (1000 / hz as u64).max(1);

    // REPLICATION / FAILOVER: adopt a prior owner's latest replicated snapshot, so the tile resumes
    // from that state (and its cooldowns) instead of empty pixels. Best-effort.
    let mut tile = match adopt_latest_snapshot(ce, cfg.tile).await {
        Ok(Some(t)) => {
            tracing::info!(tx = cfg.tile.tx, ty = cfg.tile.ty, tick = t.tick, cells = t.painted(), "adopted replicated tile snapshot on startup");
            t
        }
        Ok(None) => Tile::new(cfg.tile.tx, cfg.tile.ty),
        Err(e) => {
            tracing::debug!(error = %e, "snapshot adoption failed; starting fresh");
            Tile::new(cfg.tile.tx, cfg.tile.ty)
        }
    };

    // Liveness tracking for the "N painting" indicator (painter NodeId -> last-seen wall-clock ms).
    let mut seen: HashMap<String, u64> = HashMap::new();

    let mut tick_timer = tokio::time::interval(Duration::from_millis(dt_ms));
    tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut backoff = Duration::from_millis(250);
    tokio::pin!(shutdown);

    tracing::info!(tx = cfg.tile.tx, ty = cfg.tile.ty, host = %host_id, hz, cooldown_ms = cfg.cooldown_ms, "place tile hosting started");

    loop {
        let stream = match ce.messages_stream().await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "messages_stream open failed; backing off");
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
                continue;
            }
        };
        backoff = Duration::from_millis(250);
        tokio::pin!(stream);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    tracing::info!(tx = cfg.tile.tx, ty = cfg.tile.ty, "shutdown requested; stopping tile");
                    return Ok(());
                }

                // Fixed-rate authoritative clock tick.
                _ = tick_timer.tick() => {
                    tile.advance(dt_ms);

                    // Periodic re-advertise (DHT provider records expire).
                    if tile.tick.is_multiple_of(cfg.advertise_every)
                        && let Err(e) = ce.advertise_service(&service).await
                    {
                        tracing::debug!(error = %e, "re-advertise failed (transient)");
                    }

                    // REPLICATION: snapshot off the tick on a clone so blob I/O never stalls the loop.
                    if cfg.snapshot_every > 0 && tile.tick.is_multiple_of(cfg.snapshot_every) && tile.painted() > 0 {
                        let ce2 = ce.clone();
                        let snap_tile = tile.clone();
                        tokio::spawn(async move {
                            if let Err(e) = director::replicate_snapshot(&ce2, &snap_tile).await {
                                tracing::debug!(error = %e, "snapshot replication failed (transient)");
                            }
                        });
                    }

                    // CONSENSUS: periodically seal the canvas commit against the PoW chain.
                    if cfg.seal_every > 0 && tile.tick.is_multiple_of(cfg.seal_every) && tile.painted() > 0 {
                        let ce2 = ce.clone();
                        let seal_tile = tile.clone();
                        let host2 = host_id.clone();
                        tokio::spawn(async move {
                            if let Err(e) = director::seal_canvas(&ce2, &seal_tile, &host2).await {
                                tracing::debug!(error = %e, "canvas seal failed (transient)");
                            }
                        });
                    }
                }

                // Inbound mesh messages: authenticated paint intents.
                item = stream.next() => match item {
                    Some(Ok(m)) => {
                        if m.topic != in_topic {
                            continue;
                        }
                        let payload = match m.payload() {
                            Ok(p) => p,
                            Err(e) => { tracing::debug!(error = %e, "bad payload hex"); continue; }
                        };
                        let msg = match wire::ClientMsg::decode(&payload) {
                            Ok(msg) => msg,
                            Err(e) => { tracing::debug!(error = %e, from = %m.from, "undecodable client msg"); continue; }
                        };
                        seen.insert(m.from.clone(), now_ms());
                        let applied = room::apply_client_msg(&mut tile, &m.from, msg, cfg.cooldown_ms);
                        match applied {
                            room::Applied::Bye => { seen.remove(&m.from); }
                            room::Applied::Painted(seq) => {
                                tracing::debug!(from = %m.from, seq, "accepted paint; broadcasting tile");
                                broadcast(ce, &state_topic, &tile, &host_id, live_count(&seen, cfg.liveness_ms)).await;
                            }
                            // Hello / rejected -> still send a snapshot so a new joiner (or a rejected
                            // painter learning its cooldown) immediately sees authoritative state.
                            room::Applied::Hello | room::Applied::Rejected(_) => {
                                broadcast(ce, &state_topic, &tile, &host_id, live_count(&seen, cfg.liveness_ms)).await;
                            }
                        }
                    }
                    Some(Err(e)) => { tracing::warn!(error = %e, "message stream error; reconnecting"); break; }
                    None => { tracing::warn!("message stream ended; reconnecting"); break; }
                }
            }
        }
    }
}

/// Count painters seen within `liveness_ms` of now.
fn live_count(seen: &HashMap<String, u64>, liveness_ms: u64) -> u32 {
    let now = now_ms();
    seen.values().filter(|&&t| now.saturating_sub(t) <= liveness_ms).count() as u32
}

/// Build and publish an authoritative snapshot of the tile (best-effort).
async fn broadcast(ce: &CeClient, state_topic: &str, tile: &Tile, host: &str, painters: u32) {
    let snap = room::build_snapshot(tile, host, painters, now_ms());
    match snap.encode() {
        Ok(bytes) => {
            if let Err(e) = ce.publish(state_topic, &bytes).await {
                tracing::debug!(error = %e, "snapshot publish failed (transient)");
            }
        }
        Err(e) => tracing::warn!(error = %e, "snapshot encode failed"),
    }
}

/// Discover the NodeId of a backend currently owning `tile`, if any (via the DHT service record).
pub async fn discover_owner(ce: &CeClient, tile: TileId) -> Result<Option<String>> {
    let owners = ce.find_service(&topics::service(tile)).await?;
    Ok(owners.into_iter().next())
}

/// **Replication / failover:** find the freshest replicated snapshot for `tile` and restore its
/// [`Tile`], or `None` if no replica is announced in a short listening window.
pub async fn adopt_latest_snapshot(ce: &CeClient, tile: TileId) -> Result<Option<Tile>> {
    use futures_util::StreamExt as _;

    let topic = director::snapshot_topic(tile);
    ce.subscribe(&topic).await?;

    let mut best: Option<director::SnapshotAnnounce> = None;
    let listen = async {
        if let Ok(stream) = ce.messages_stream().await {
            tokio::pin!(stream);
            while let Some(Ok(m)) = stream.next().await {
                if m.topic != topic {
                    continue;
                }
                if let Ok(bytes) = m.payload()
                    && let Ok(ann) = serde_json::from_slice::<director::SnapshotAnnounce>(&bytes)
                    && best.as_ref().map(|b| ann.tick > b.tick).unwrap_or(true)
                {
                    best = Some(ann);
                }
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(6), listen).await;

    match best {
        Some(ann) => Ok(Some(director::restore_snapshot(ce, &ann.cid).await?)),
        None => Ok(None),
    }
}

/// Convenience: connect to the local node and host `tile` forever (until ctrl-c).
pub async fn host_local(tile: TileId, hz: u32, cooldown_ms: u64) -> Result<()> {
    let ce = CeClient::local();
    if !ce.health().await.unwrap_or(false) {
        return Err(anyhow!(
            "local CE node is not reachable at {} — start it with `ce start`",
            ce.base_url()
        ));
    }
    let cfg = TileConfig { tile, hz, cooldown_ms, ..Default::default() };
    run_tile(&ce, cfg, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_names_are_tile_keyed() {
        let t = TileId::new(1, 2);
        assert_eq!(topics::input(t), "ce-game/place/t1_2/in");
        assert_eq!(topics::state(t), "ce-game/place/t1_2/state");
        assert_ne!(topics::input(TileId::new(0, 0)), topics::input(TileId::new(0, 1)));
    }

    #[test]
    fn default_config_is_sane() {
        let c = TileConfig::default();
        assert_eq!(c.hz, 10);
        assert!(c.cooldown_ms > 0);
        assert!(c.advertise_every > 0);
    }

    #[test]
    fn live_count_respects_liveness_window() {
        let mut seen = HashMap::new();
        let now = now_ms();
        seen.insert("fresh".to_string(), now);
        seen.insert("stale".to_string(), now.saturating_sub(20_000));
        assert_eq!(live_count(&seen, 8000), 1);
    }

    #[test]
    fn now_ms_is_nonzero() {
        assert!(now_ms() > 0);
    }
}
