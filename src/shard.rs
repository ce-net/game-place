//! Sharding & placement — how CE Place spreads one logical canvas across **many nodes**.
//!
//! The canvas is a grid of `TILE x TILE` tiles. A tile id `(tx, ty)` is the **shard key**. This
//! module is the pure decision layer that answers, with no coordinator:
//!
//! * **Which node owns a tile?** [`tile_owner`] is a **rendezvous hash** (highest-random-weight) of
//!   the tile id over the candidate hosts. Every node computes the same winner, so the tiles of a
//!   busy canvas spread evenly across the mesh and only `~1/N` tiles move when a node joins/leaves.
//!   This is the **distribution + concurrency** substrate: each tile is an independent authoritative
//!   cell, so the whole canvas is hosted by many nodes at once with zero shared write state.
//!
//! * **Where should a tile's cell be placed, latency-first?** When several hosts are capable,
//!   [`best_host`] folds measured RTT and capacity into one score and prefers the lowest-latency
//!   one. A client symmetrically uses [`nearest_owner`] to find the closest live owner to write to.
//!
//! Everything here is pure (no mesh I/O) so the math is unit-tested without a node; the I/O that
//! gathers the atlas/netgraph and calls `mesh_deploy` lives in [`crate::director`].

use std::collections::HashMap;

/// A tile identity. `(tx, ty)` are tile coordinates in the canvas grid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TileId {
    pub tx: u32,
    pub ty: u32,
}

impl std::fmt::Display for TileId {
    /// `tx,ty` — the exact form [`crate::main`]'s `parse_tile` accepts, so `default_values_t`
    /// round-trips through clap.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{},{}", self.tx, self.ty)
    }
}

impl TileId {
    pub fn new(tx: u32, ty: u32) -> Self {
        TileId { tx, ty }
    }

    /// The room/shard name a tile maps to — the unit a backend instance hosts and a client
    /// subscribes to. Stable and collision-free for distinct tiles.
    pub fn shard_name(&self) -> String {
        format!("t{}_{}", self.tx, self.ty)
    }

    /// Parse a shard name produced by [`shard_name`](Self::shard_name) back into a tile id.
    pub fn from_shard_name(name: &str) -> Option<TileId> {
        let rest = name.strip_prefix('t')?;
        let (a, b) = rest.split_once('_')?;
        Some(TileId::new(a.parse().ok()?, b.parse().ok()?))
    }

    /// Map an absolute canvas cell `(cx, cy)` (in whole-canvas coordinates) to the tile that owns it.
    pub fn for_cell(cx: u32, cy: u32, tile_size: u32) -> TileId {
        TileId::new(cx / tile_size, cy / tile_size)
    }
}

/// FNV-1a/64 over bytes — the crate's one hash family, so sharding, hue, and the canvas all hash
/// consistently.
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// Rendezvous weight of placing `tile` on `node_id`. The node with the highest weight owns the
/// tile. We hash the tile id and node id separately then mix, so a node id close in bytes to another
/// does not produce a close weight (good spread).
pub fn rendezvous_weight(tile: TileId, node_id: &str) -> u64 {
    let a = fnv1a64(&[tile.tx.to_le_bytes(), tile.ty.to_le_bytes()].concat());
    let b = fnv1a64(node_id.as_bytes());
    let mut h = a ^ b.wrapping_mul(0x9e3779b97f4a7c15);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

/// Rendezvous-hash shard assignment: of `candidates`, the node id that should own `tile`.
/// Deterministic and coordinator-free; `None` only if `candidates` is empty.
pub fn tile_owner(tile: TileId, candidates: &[String]) -> Option<&str> {
    candidates
        .iter()
        .max_by(|x, y| {
            rendezvous_weight(tile, x)
                .cmp(&rendezvous_weight(tile, y))
                // Tie-break deterministically by smaller id, so all nodes agree on exact ties.
                .then_with(|| y.as_str().cmp(x.as_str()))
        })
        .map(String::as_str)
}

/// A candidate host with the inputs that decide placement: capacity and distance.
#[derive(Debug, Clone, PartialEq)]
pub struct HostCandidate {
    pub node_id: String,
    pub cpu_cores: u32,
    pub mem_mb: u32,
    pub running_jobs: u32,
    /// Round-trip latency in ms, if the local node has a measurement; `None` = unknown.
    pub rtt_ms: Option<f64>,
    /// True if the node advertises it can host a Place tile cell.
    pub can_host: bool,
}

impl HostCandidate {
    pub fn is_capable(&self, min_cores: u32, min_mem_mb: u32) -> bool {
        self.can_host && self.cpu_cores >= min_cores && self.mem_mb >= min_mem_mb
    }

    /// Placement score — **higher is better**, latency-first. A tile's authoritative cell should run
    /// where writers feel it least, so latency dominates; spare capacity and idleness break ties.
    pub fn score(&self) -> f64 {
        let rtt = self.rtt_ms.unwrap_or(120.0).max(0.0);
        let latency = 1000.0 / (40.0 + rtt);
        let capacity = 1.0 + (self.cpu_cores as f64).min(32.0) / 32.0;
        let idle = 1.0 / (1.0 + self.running_jobs as f64 * 0.25);
        latency * capacity * idle
    }
}

/// Pick the best host to **place** a tile's authoritative cell on: among capable candidates, the
/// highest [`HostCandidate::score`] (latency-first); ties broken by the lexicographically smallest
/// id so the choice is deterministic. `None` if no candidate is capable.
pub fn best_host(candidates: &[HostCandidate], min_cores: u32, min_mem_mb: u32) -> Option<&HostCandidate> {
    candidates
        .iter()
        .filter(|c| c.is_capable(min_cores, min_mem_mb))
        .max_by(|a, b| {
            a.score()
                .total_cmp(&b.score())
                .then_with(|| b.node_id.cmp(&a.node_id))
        })
}

/// A client's view: of the nodes currently advertising a tile, the **nearest** one to write to,
/// by lowest measured RTT; unmeasured hosts fall back to the smallest id. `None` if `owners` empty.
pub fn nearest_owner<'a>(owners: &'a [String], rtt: &HashMap<String, f64>) -> Option<&'a str> {
    if owners.is_empty() {
        return None;
    }
    let measured = owners
        .iter()
        .filter_map(|h| rtt.get(h).map(|r| (h, *r)))
        .min_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
    if let Some((h, _)) = measured {
        return Some(h.as_str());
    }
    owners.iter().min().map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(id: &str, cores: u32, mem: u32, jobs: u32, rtt: Option<f64>, host: bool) -> HostCandidate {
        HostCandidate { node_id: id.into(), cpu_cores: cores, mem_mb: mem, running_jobs: jobs, rtt_ms: rtt, can_host: host }
    }

    #[test]
    fn shard_name_roundtrips() {
        let t = TileId::new(12, 7);
        assert_eq!(t.shard_name(), "t12_7");
        assert_eq!(TileId::from_shard_name("t12_7"), Some(t));
        assert_eq!(TileId::from_shard_name("nope"), None);
        assert_eq!(TileId::from_shard_name("t12"), None);
    }

    #[test]
    fn cell_maps_to_tile() {
        // 16-cell tiles: cell (33, 5) -> tile (2, 0).
        assert_eq!(TileId::for_cell(33, 5, 16), TileId::new(2, 0));
        assert_eq!(TileId::for_cell(0, 0, 16), TileId::new(0, 0));
        assert_eq!(TileId::for_cell(16, 16, 16), TileId::new(1, 1));
    }

    #[test]
    fn rendezvous_is_deterministic_and_key_sensitive() {
        let t = TileId::new(3, 4);
        assert_eq!(rendezvous_weight(t, "nodeA"), rendezvous_weight(t, "nodeA"));
        assert_ne!(rendezvous_weight(t, "nodeA"), rendezvous_weight(t, "nodeB"));
        assert_ne!(rendezvous_weight(t, "nodeA"), rendezvous_weight(TileId::new(4, 3), "nodeA"));
    }

    #[test]
    fn tiles_spread_across_nodes() {
        // Many tiles over a handful of nodes must use most nodes — the concurrency story: the canvas
        // is hosted by many nodes at once, no single hot owner.
        let nodes: Vec<String> = (0..6).map(|i| format!("node{i}")).collect();
        let mut used = std::collections::HashSet::new();
        for tx in 0..16 {
            for ty in 0..16 {
                used.insert(tile_owner(TileId::new(tx, ty), &nodes).unwrap().to_string());
            }
        }
        assert!(used.len() >= 5, "tiles should spread across most nodes, used {}", used.len());
    }

    #[test]
    fn tiles_distribute_roughly_evenly() {
        // No node should own a wildly disproportionate share — HRW gives ~1/N each.
        let nodes: Vec<String> = (0..4).map(|i| format!("n{i}")).collect();
        let mut counts: HashMap<String, u32> = HashMap::new();
        let mut total = 0;
        for tx in 0..20 {
            for ty in 0..20 {
                *counts.entry(tile_owner(TileId::new(tx, ty), &nodes).unwrap().to_string()).or_default() += 1;
                total += 1;
            }
        }
        let ideal = total / nodes.len() as u32;
        for (n, c) in &counts {
            assert!(*c > ideal / 2 && *c < ideal * 2, "node {n} owns {c} tiles, ideal ~{ideal}");
        }
    }

    #[test]
    fn shard_is_minimally_disruptive_on_node_removal() {
        // Removing one node should only reassign tiles that lived on it — HRW's whole point.
        let full: Vec<String> = (0..8).map(|i| format!("n{i}")).collect();
        let removed = "n3";
        let reduced: Vec<String> = full.iter().filter(|n| *n != removed).cloned().collect();
        let mut moved = 0;
        let total = 400;
        for k in 0..total {
            let tile = TileId::new(k % 20, k / 20);
            let before = tile_owner(tile, &full).unwrap().to_string();
            let after = tile_owner(tile, &reduced).unwrap().to_string();
            if before != after {
                moved += 1;
                assert_eq!(before, removed, "only tiles on the removed node should move");
            }
        }
        assert!(moved < total / 3, "HRW should move ~1/N tiles, moved {moved}/{total}");
    }

    #[test]
    fn best_host_prefers_low_latency_capable_node() {
        let cands = vec![
            cand("fardc", 32, 64000, 0, Some(220.0), true),
            cand("nearby", 4, 8000, 1, Some(15.0), true),
            cand("tiny", 1, 256, 0, Some(10.0), true),
        ];
        let best = best_host(&cands, 2, 1000).unwrap();
        assert_eq!(best.node_id, "nearby");
    }

    #[test]
    fn best_host_excludes_incapable_and_non_hosts() {
        let cands = vec![
            cand("nothost", 32, 64000, 0, Some(5.0), false),
            cand("ok", 2, 2000, 0, Some(80.0), true),
        ];
        assert_eq!(best_host(&cands, 2, 1000).unwrap().node_id, "ok");
        assert!(best_host(&[cand("x", 1, 100, 0, Some(1.0), true)], 4, 8000).is_none());
    }

    #[test]
    fn best_host_tie_breaks_deterministically() {
        let cands = vec![
            cand("zzz", 4, 4000, 0, Some(50.0), true),
            cand("aaa", 4, 4000, 0, Some(50.0), true),
        ];
        assert_eq!(best_host(&cands, 1, 1000).unwrap().node_id, "aaa");
    }

    #[test]
    fn nearest_owner_picks_closest_then_falls_back() {
        let owners: Vec<String> = ["h1", "h2", "h3"].iter().map(|s| s.to_string()).collect();
        let mut rtt = HashMap::new();
        rtt.insert("h1".to_string(), 90.0);
        rtt.insert("h2".to_string(), 12.0);
        rtt.insert("h3".to_string(), 45.0);
        assert_eq!(nearest_owner(&owners, &rtt), Some("h2"));
        // No measurements -> smallest id deterministically.
        let unmeasured: Vec<String> = ["zeta", "alpha"].iter().map(|s| s.to_string()).collect();
        assert_eq!(nearest_owner(&unmeasured, &HashMap::new()), Some("alpha"));
        assert_eq!(nearest_owner(&[], &HashMap::new()), None);
    }
}
