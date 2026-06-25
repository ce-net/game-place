//! Director — the thin **mesh I/O** layer that turns the pure decision modules ([`crate::shard`],
//! [`crate::snapshot`], [`crate::consensus`]) into real CE SDK calls. Everything testable lives in
//! those pure modules; this module is deliberately small and is the only place that touches the
//! network, so each showcased capability maps to a concrete `ce-rs` call:
//!
//! | Showcase | What the director does | SDK call |
//! |---|---|---|
//! | **Distribution** | place a tile's authoritative cell on a chosen node | [`CeClient::mesh_deploy`] |
//! | **Latency** | gather capacity + measured RTT, score, pick the closest capable host | [`CeClient::atlas`], [`CeClient::netgraph`] |
//! | **Concurrency** | rendezvous-hash a tile to an owner so many tiles spread across the mesh | (pure: [`crate::shard::tile_owner`]) |
//! | **Replication** | snapshot tile state to a content-addressed object, advertise + announce the CID | [`CeClient::put_object`], [`CeClient::advertise_service`], [`CeClient::publish`] |
//! | **Consensus** | seal the canvas commit's CID against the PoW beacon, broadcast the seal | [`CeClient::put_object`], [`CeClient::beacon`], [`CeClient::publish`] |
//! | **Economy** | open a payment channel to a hosting node and sign per-paint receipts | [`CeClient::channel_open`], [`CeClient::sign_receipt`] |
//!
//! These are `async` and hit the local node, so they are not unit-tested here (the deterministic
//! logic they wrap is). Failures are returned to the caller, which logs and continues — a transient
//! mesh hiccup must never take a tile down.

use std::collections::HashMap;

use anyhow::{Context, Result};
use ce_rs::{Amount, BidSpec, CeClient};

use crate::canvas::Tile;
use crate::consensus::{CanvasCommit, Seal};
use crate::room::topics;
use crate::shard::{best_host, nearest_owner, tile_owner, HostCandidate, TileId};
use crate::snapshot::TileSnapshot;

/// Minimum capacity the director requires of a host before it will place a tile cell there.
pub const MIN_CORES: u32 = 1;
/// Minimum memory (MB) the director requires of a host before placing a tile cell.
pub const MIN_MEM_MB: u32 = 64;

/// Build the [`HostCandidate`] set from the live node view: the capacity atlas (cores/mem/load and
/// the `place` self-tag that signals "I can host a tile cell") joined with the latency graph (RTT
/// per peer). This is the **latency + distribution** input that `best_host`/`nearest_owner`/
/// `tile_owner` all consume.
pub async fn gather_candidates(ce: &CeClient) -> Result<Vec<HostCandidate>> {
    let atlas = ce.atlas().await.context("atlas")?;
    let rtt: HashMap<String, f64> = match ce.netgraph().await {
        Ok(edges) => edges.into_iter().map(|e| (e.peer, e.rtt_ms)).collect(),
        Err(e) => {
            tracing::debug!(error = %e, "netgraph unavailable; placing without measured latency");
            HashMap::new()
        }
    };

    Ok(atlas
        .into_iter()
        .map(|a| HostCandidate {
            rtt_ms: rtt.get(&a.node_id).copied(),
            // A node advertises hostability with the `place` tag; absent that we still consider any
            // general-purpose node capable, so a fresh mesh with no place-tagged nodes can host.
            can_host: a.has_tag("place") || a.has_tag("docker") || a.has_tag("linux") || a.tags.is_empty(),
            node_id: a.node_id,
            cpu_cores: a.cpu_cores,
            mem_mb: a.mem_mb,
            running_jobs: a.running_jobs,
        })
        .collect())
}

/// **Concurrency / distribution:** coordinator-free shard assignment — of the currently-capable
/// hosts, which one owns `tile` by rendezvous hash. Every node computes the same answer, so a busy
/// canvas's tiles spread evenly across the mesh with no scheduler. `None` if no host is capable.
pub async fn tile_owner_node(ce: &CeClient, tile: TileId) -> Result<Option<String>> {
    let cands = gather_candidates(ce).await?;
    let ids: Vec<String> = cands
        .into_iter()
        .filter(|c| c.is_capable(MIN_CORES, MIN_MEM_MB))
        .map(|c| c.node_id)
        .collect();
    Ok(tile_owner(tile, &ids).map(|s| s.to_string()))
}

/// **Distribution + latency:** decide where a tile's authoritative cell *should* run, latency-first.
/// Returns the chosen host NodeId, or `None` if no candidate is capable. [`deploy_tile_cell`] acts
/// on it.
pub async fn choose_host(ce: &CeClient, _tile: TileId) -> Result<Option<String>> {
    let cands = gather_candidates(ce).await?;
    Ok(best_host(&cands, MIN_CORES, MIN_MEM_MB).map(|c| c.node_id.clone()))
}

/// **Distribution:** place the cell that hosts `tile` on `node_id` over the mesh (`mesh_deploy`).
/// The deployed cell runs `game-place host --tile tx,ty` — the very binary this crate builds — so
/// the authoritative single-writer for that shard runs on the chosen node, not on a client.
///
/// `image` carries the `game-place` binary; `grant` is an optional CE capability token authorizing
/// the deploy on the target. Returns the host-assigned job id.
pub async fn deploy_tile_cell(
    ce: &CeClient,
    node_id: &str,
    tile: TileId,
    image: &str,
    duration_secs: u64,
    bid: Amount,
    grant: Option<&str>,
) -> Result<String> {
    let spec = BidSpec {
        image: image.to_string(),
        cmd: vec![
            "game-place".into(),
            "host".into(),
            "--tile".into(),
            format!("{},{}", tile.tx, tile.ty),
        ],
        cpu_cores: MIN_CORES,
        mem_mb: MIN_MEM_MB as u64,
        duration_secs,
        bid,
    };
    let job_id = ce
        .mesh_deploy(node_id, &spec, grant)
        .await
        .with_context(|| format!("mesh_deploy tile {:?} on {node_id}", (tile.tx, tile.ty)))?;
    tracing::info!(tx = tile.tx, ty = tile.ty, node_id, job_id, "deployed authoritative tile cell on chosen host");
    Ok(job_id)
}

/// A client's latency-aware owner pick: of the nodes currently advertising `tile`, the **nearest**
/// one to write to (lowest measured RTT). `None` if nobody hosts the tile.
pub async fn nearest_tile_owner(ce: &CeClient, tile: TileId) -> Result<Option<String>> {
    let owners = ce.find_service(&topics::service(tile)).await.context("find_service")?;
    if owners.is_empty() {
        return Ok(None);
    }
    let rtt: HashMap<String, f64> = match ce.netgraph().await {
        Ok(edges) => edges.into_iter().map(|e| (e.peer, e.rtt_ms)).collect(),
        Err(_) => HashMap::new(),
    };
    Ok(nearest_owner(&owners, &rtt).map(|s| s.to_string()))
}

/// **Replication:** snapshot a tile to a content-addressed object, advertise that this node holds a
/// recent replica, and announce the fresh CID on the tile's snapshot topic. Returns the CID.
pub async fn replicate_snapshot(ce: &CeClient, tile: &Tile) -> Result<String> {
    let snap = TileSnapshot::capture(tile);
    let bytes = snap.encode().context("encode snapshot")?;
    let cid = ce.put_object(&bytes).await.context("put_object snapshot")?;
    let tid = TileId::new(tile.tx, tile.ty);
    if let Err(e) = ce.advertise_service(&snapshot_service(tid)).await {
        tracing::debug!(error = %e, "snapshot-service advertise failed (continuing)");
    }
    let ann = SnapshotAnnounce { cid: cid.clone(), tick: snap.tick };
    if let Ok(b) = serde_json::to_vec(&ann)
        && let Err(e) = ce.publish(&snapshot_topic(tid), &b).await
    {
        tracing::debug!(error = %e, "snapshot CID announce failed (continuing)");
    }
    tracing::debug!(tx = tile.tx, ty = tile.ty, cid, tick = snap.tick, "replicated tile snapshot to blob store");
    Ok(cid)
}

/// Restore a [`Tile`] from a replicated snapshot object by CID — what a new owner calls after taking
/// over a tile so it resumes from the last replicated state with bounded loss instead of empty.
pub async fn restore_snapshot(ce: &CeClient, cid: &str) -> Result<Tile> {
    let bytes = ce.get_object(cid).await.with_context(|| format!("get_object {cid}"))?;
    let snap = TileSnapshot::decode(&bytes).context("decode snapshot")?;
    tracing::info!(cid, tick = snap.tick, cells = snap.cells.len(), "restored tile from replicated snapshot");
    Ok(snap.restore())
}

/// DHT service name under which holders of a tile's latest replica advertise.
pub fn snapshot_service(tile: TileId) -> String {
    format!("{}/snap", topics::service(tile))
}

/// Pubsub topic a host announces each freshly-replicated snapshot's CID on.
pub fn snapshot_topic(tile: TileId) -> String {
    format!("{}/snap", topics::service(tile))
}

/// An announcement that a fresh snapshot exists: its content id and the tick it captures.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SnapshotAnnounce {
    pub cid: String,
    pub tick: u64,
}

/// **Consensus:** seal a tile's canonical canvas commit against the PoW chain and broadcast the
/// [`Seal`], so the canvas and per-painter contributions are verifiable by a stranger and
/// unforgeable by the host.
///
/// 1. Reduce the tile to a canonical [`CanvasCommit`] (deterministic bytes -> reproducible CID).
/// 2. `put_object` it — the CID is a tamper-evident fingerprint of the canvas + credits.
/// 3. Bind the CID to the current PoW [`beacon`](CeClient::beacon) to form a [`Seal`].
/// 4. Publish it on the tile's `seal` topic for clients to display and verify.
pub async fn seal_canvas(ce: &CeClient, tile: &Tile, host: &str) -> Result<Seal> {
    let commit = CanvasCommit::from_tile(tile);
    let bytes = commit.encode().context("encode commit")?;
    let cid = ce.put_object(&bytes).await.context("put_object commit")?;
    let beacon = ce.beacon().await.context("beacon")?;
    let seal = Seal::seal(&commit, &cid, beacon.height, &beacon.hash, host);
    let frame = seal.encode().context("encode seal")?;
    ce.publish(&seal_topic(TileId::new(tile.tx, tile.ty)), &frame).await.context("publish seal")?;
    tracing::info!(tx = tile.tx, ty = tile.ty, cid, height = beacon.height, digest = seal.digest, "sealed tamper-proof canvas against the PoW chain");
    Ok(seal)
}

/// The tile's seal topic: where the host broadcasts [`Seal`]s and clients listen to render the
/// verified, chain-anchored canvas commitment.
pub fn seal_topic(tile: TileId) -> String {
    format!("{}/seal", topics::service(tile))
}

/// **Economy / marketplace:** open a payment channel from this client to the `host` that runs a
/// tile, funding `capacity` credits with an `expiry_height` deadline. Returns the channel id. A
/// client then [`sign_paint_receipt`]s incrementally as it paints, paying the host per action — the
/// marketplace angle that makes hosting a tile a paid service rather than charity.
pub async fn open_hosting_channel(
    ce: &CeClient,
    host: &str,
    capacity: Amount,
    expiry_height: u64,
) -> Result<String> {
    let id = ce
        .channel_open(host, capacity, expiry_height)
        .await
        .with_context(|| format!("channel_open to tile host {host}"))?;
    tracing::info!(host, channel_id = %id, "opened hosting payment channel for tile writes");
    Ok(id)
}

/// **Economy:** sign an off-chain receipt authorizing `cumulative` total credits to `host` on
/// `channel_id` — called after each accepted paint, so the painter pays the hosting node per action.
/// The host redeems the highest receipt with `channel_close` at the end.
pub async fn sign_paint_receipt(
    ce: &CeClient,
    channel_id: &str,
    host: &str,
    cumulative: Amount,
) -> Result<()> {
    let r = ce
        .sign_receipt(channel_id, host, cumulative)
        .await
        .context("sign_receipt for paint")?;
    tracing::debug!(channel_id, host, cumulative = %r.cumulative, "signed per-paint payment receipt");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The director is wired SDK I/O; its deterministic decisions are tested in shard/snapshot/
    // consensus. These pin the pure string/topic helpers clients and standby owners must agree on.

    #[test]
    fn seal_topic_is_tile_scoped_and_stable() {
        assert_eq!(seal_topic(TileId::new(1, 2)), "ce-game/place/t1_2/seal");
        assert_ne!(seal_topic(TileId::new(1, 2)), seal_topic(TileId::new(2, 1)));
    }

    #[test]
    fn snapshot_service_is_distinct_from_owner_service() {
        let t = TileId::new(3, 3);
        assert_eq!(snapshot_service(t), "ce-game/place/t3_3/snap");
        assert_ne!(snapshot_service(t), topics::service(t));
    }
}
