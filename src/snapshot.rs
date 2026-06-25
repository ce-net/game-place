//! Replication — periodic authoritative tile snapshots to **content-addressed blobs**, for
//! crash-recovery and tile-owner failover.
//!
//! A tile's authoritative state lives in one host's [`Tile`]. If that host crashes or the tile is
//! re-sharded onto another node (an owner left/joined), the live pixels would be lost — unless they
//! were **replicated**. CE's content-addressed object store ([`ce_rs::CeClient::put_object`] /
//! [`get_object`](ce_rs::CeClient::get_object)) is the perfect substrate: the host serializes the
//! tile to a [`TileSnapshot`] every few seconds and `put_object`s it; the returned CID is a durable,
//! verifiable handle that any node which fetches it then caches — so every holder is a CDN edge and
//! the new owner can pull the latest CID from any of them and resume with bounded loss.
//!
//! [`TileSnapshot`] is a faithful, deterministic capture: `restore(&capture(t))` reproduces the same
//! observable tile (pixels, write counter, cooldowns, contributions), which makes failover seamless
//! and the cooldown un-resettable by a malicious re-host. Pure; the snapshot-every-N-ticks I/O lives
//! in [`crate::director`] / [`crate::lib`].

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::canvas::{Pixel, Tile};

/// Format version so a future field change can be migrated rather than mis-read.
pub const SNAPSHOT_VERSION: u32 = 1;

/// A serializable painted cell, with its local index, for compact deterministic storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CellSnap {
    pub idx: u32,
    pub color: u8,
    pub by: String,
    pub seq: u64,
    pub at_tick: u64,
}

/// A full, deterministic snapshot of one tile. Stored as a content-addressed object; its CID is the
/// failover handle. Round-trips faithfully so a new owner resumes the exact state — crucially
/// including `last_paint_ms`, so a re-host cannot be tricked into clearing everyone's cooldown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TileSnapshot {
    pub version: u32,
    pub tx: u32,
    pub ty: u32,
    pub now_ms: u64,
    pub tick: u64,
    pub next_seq: u64,
    /// Painted cells, sorted by index for reproducible bytes (hence reproducible CID).
    pub cells: Vec<CellSnap>,
    /// Per-identity last-paint times (sorted by id) — preserved so cooldown survives failover.
    pub last_paint_ms: Vec<(String, u64)>,
    /// Per-identity contribution counts (sorted by id).
    pub contributions: Vec<(String, u64)>,
}

impl TileSnapshot {
    /// Capture the full authoritative state of `tile`. All vectors are sorted so identical state
    /// yields identical bytes (and thus the same `put_object` CID).
    pub fn capture(tile: &Tile) -> Self {
        let mut cells: Vec<CellSnap> = tile
            .pixels
            .iter()
            .map(|(&idx, p)| CellSnap {
                idx,
                color: p.color,
                by: p.by.clone(),
                seq: p.seq,
                at_tick: p.at_tick,
            })
            .collect();
        cells.sort_by_key(|c| c.idx);

        let mut last_paint_ms: Vec<(String, u64)> =
            tile.last_paint_ms.iter().map(|(k, v)| (k.clone(), *v)).collect();
        last_paint_ms.sort();

        let mut contributions: Vec<(String, u64)> =
            tile.contributions.iter().map(|(k, v)| (k.clone(), *v)).collect();
        contributions.sort();

        TileSnapshot {
            version: SNAPSHOT_VERSION,
            tx: tile.tx,
            ty: tile.ty,
            now_ms: tile.now_ms,
            tick: tile.tick,
            next_seq: tile.next_seq,
            cells,
            last_paint_ms,
            contributions,
        }
    }

    /// Rebuild a [`Tile`] from this snapshot — what a new owner calls after fetching the latest CID,
    /// so the tile resumes from replicated state instead of empty pixels and a reset cooldown.
    pub fn restore(&self) -> Tile {
        let mut tile = Tile::new(self.tx, self.ty);
        tile.now_ms = self.now_ms;
        tile.tick = self.tick;
        tile.next_seq = self.next_seq;
        let mut pixels = HashMap::new();
        for c in &self.cells {
            pixels.insert(
                c.idx,
                Pixel { color: c.color, by: c.by.clone(), seq: c.seq, at_tick: c.at_tick },
            );
        }
        tile.pixels = pixels;
        tile.last_paint_ms = self.last_paint_ms.iter().cloned().collect();
        tile.contributions = self.contributions.iter().cloned().collect();
        tile
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let snap: TileSnapshot = serde_json::from_slice(bytes)?;
        if snap.version != SNAPSHOT_VERSION {
            anyhow::bail!("unsupported tile snapshot version {}", snap.version);
        }
        Ok(snap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn busy_tile() -> Tile {
        let mut t = Tile::new(2, 3);
        t.paint(1, 1, 4, "alice", 0).unwrap();
        t.paint(2, 2, 5, "bob", 0).unwrap();
        t.paint(1, 1, 6, "carol", 0).unwrap(); // contests a cell -> higher seq wins
        t.advance(500);
        t.paint(3, 3, 7, "alice", 0).unwrap();
        t
    }

    #[test]
    fn capture_then_restore_is_faithful() {
        let original = busy_tile();
        let restored = TileSnapshot::capture(&original).restore();
        assert_eq!(restored, original, "restore reproduces the exact tile");
        // Spot-check the contested cell and the cooldown clock survived.
        assert_eq!(restored.get(1, 1).unwrap().color, 6);
        assert_eq!(restored.now_ms, original.now_ms);
        assert_eq!(restored.next_seq, original.next_seq);
    }

    #[test]
    fn cooldown_survives_failover() {
        // The keystone for the consensus story: a re-host must NOT clear an identity's cooldown.
        let mut t = Tile::new(0, 0);
        t.paint(0, 0, 1, "alice", 1000).unwrap();
        let restored = TileSnapshot::capture(&t).restore();
        // alice is still on cooldown on the restored tile.
        assert_eq!(restored.cooldown_remaining("alice", 1000), 1000);
    }

    #[test]
    fn restored_tile_continues_deterministically() {
        let original = busy_tile();
        let mut restored = TileSnapshot::capture(&original).restore();
        let mut original = original;
        for i in 0..10u32 {
            original.advance(100);
            restored.advance(100);
            let _ = original.paint(i % 16, 0, (i % 30) as u8, "writer", 50);
            let _ = restored.paint(i % 16, 0, (i % 30) as u8, "writer", 50);
        }
        assert_eq!(TileSnapshot::capture(&original), TileSnapshot::capture(&restored));
    }

    #[test]
    fn encode_roundtrips_and_cid_is_stable() {
        let snap = TileSnapshot::capture(&busy_tile());
        let bytes = snap.encode().unwrap();
        assert_eq!(TileSnapshot::decode(&bytes).unwrap(), snap);
        // Same state -> same bytes -> same put_object CID.
        let again = TileSnapshot::capture(&snap.restore());
        assert_eq!(again.encode().unwrap(), bytes);
    }

    #[test]
    fn decode_rejects_wrong_version() {
        let mut snap = TileSnapshot::capture(&busy_tile());
        snap.version = 999;
        assert!(TileSnapshot::decode(&snap.encode().unwrap()).is_err());
    }
}
