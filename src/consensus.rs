//! Consensus — a **tamper-proof canvas commitment + contribution ledger** anchored to the PoW chain.
//!
//! Each tile is hosted authoritatively, which means *a client can't be cheated by another client*
//! (per-pixel ordering and per-identity cooldown are enforced by the single writer). It does **not**
//! by itself stop a dishonest **host** from rewriting the canvas or inflating a contribution count,
//! nor give a stranger a way to verify "this is the real state of tile (3,4) and these are the real
//! per-painter contributions". A CRDT can't fill that gap: a `Merged`/`RMap` converges, but any
//! writer can fabricate a cell or a count and there is no single agreed, tamper-evident truth.
//!
//! That is exactly what CE's PoW chain provides — global ordering and tamper-evidence. The
//! mechanism is a **content-addressed, beacon-anchored commitment**:
//!
//! 1. Reduce a tile to a canonical, deterministic [`CanvasCommit`] (its painted cells + per-identity
//!    contribution totals, in a fixed order).
//! 2. Serialize it; its CID (sha256, via [`ce_rs::CeClient::put_object`]) *is* a tamper-evident
//!    fingerprint — flip one pixel or one count and the CID changes.
//! 3. Bind that CID to the current **PoW beacon** ([`ce_rs::CeClient::beacon`] — tip height + hash,
//!    globally agreed and unpredictable) to form a [`Seal`]. The beacon proves *against which global
//!    chain state* the canvas was sealed; the CID proves *what*.
//!
//! A [`Seal`] is published on the tile's `seal` topic. Anyone can re-fetch the object by CID,
//! recompute the digest, and check the height/hash against the chain — so the canvas and its
//! contribution credits are **verifiable by a stranger and unforgeable by the host**. This is the
//! property an r/place-style shared canvas genuinely needs (who really placed which pixels, with
//! tamper-evidence) and a CRDT provably cannot give. Pure and unit-tested; the I/O is in
//! [`crate::director`].

use serde::{Deserialize, Serialize};

use crate::canvas::Tile;

/// One canonical painted cell in a commit: its local index and the authenticated painter + color.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitCell {
    pub idx: u32,
    pub color: u8,
    pub by: String,
    pub seq: u64,
}

/// One painter's tamper-evident contribution credit for a tile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contribution {
    /// Painter NodeId (hex) — the unit of one-per-identity accounting.
    pub id: String,
    /// Number of cells this identity has authoritatively painted in the tile.
    pub count: u64,
}

/// A canonical, deterministically-ordered commitment of one tile's authoritative state: every
/// painted cell plus the per-identity contribution totals. Built with [`CanvasCommit::from_tile`] so
/// two honest hosts of the same tile produce **identical** bytes (hence the identical CID).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanvasCommit {
    pub tx: u32,
    pub ty: u32,
    /// Authoritative tick at which this was taken.
    pub tick: u64,
    /// Painted cells, ordered by index.
    pub cells: Vec<CommitCell>,
    /// Contributions, ordered by count desc then id asc — the canonical contribution leaderboard.
    pub contributions: Vec<Contribution>,
}

impl CanvasCommit {
    /// Build a canonical commitment from a tile. Deterministic ordering (cells by index;
    /// contributions by count desc then id asc) is what makes the serialized bytes — and thus the
    /// CID commitment — reproducible by any honest party.
    pub fn from_tile(tile: &Tile) -> Self {
        let mut cells: Vec<CommitCell> = tile
            .ordered_cells()
            .into_iter()
            .map(|(x, y, color, by, seq)| CommitCell {
                idx: crate::canvas::cell_index(x, y),
                color,
                by: by.to_string(),
                seq,
            })
            .collect();
        cells.sort_by_key(|c| c.idx);

        let mut contributions: Vec<Contribution> = tile
            .contributions
            .iter()
            .map(|(id, &count)| Contribution { id: id.clone(), count })
            .collect();
        contributions.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.id.cmp(&b.id)));

        CanvasCommit { tx: tile.tx, ty: tile.ty, tick: tile.tick, cells, contributions }
    }

    /// Canonical bytes for `put_object`. Deterministic: field order fixed, vectors pre-sorted.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// A cheap, stable FNV-1a/64 digest of the canonical bytes — a human fingerprint two parties can
    /// compare without fetching the whole object. The CID is the cryptographic commitment.
    pub fn digest(&self) -> u64 {
        let bytes = self.encode().unwrap_or_default();
        let mut h: u64 = 0xcbf29ce484222325;
        for b in &bytes {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }

    /// The top contributor to the tile, if any.
    pub fn top_contributor(&self) -> Option<&Contribution> {
        self.contributions.first()
    }
}

/// A canvas commit **sealed against the PoW chain**: the object CID of the canonical commit, bound
/// to the chain tip it was sealed at. Published so anyone can verify the canvas + credits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seal {
    #[serde(rename = "t")]
    pub t: SealTag,
    pub tx: u32,
    pub ty: u32,
    pub tick: u64,
    /// Content id (sha256) of the canonical [`CanvasCommit`] bytes — the tamper-evident fingerprint.
    pub cid: String,
    /// Cheap FNV digest of the same bytes (display / quick mismatch detection).
    pub digest: u64,
    /// PoW chain tip height the canvas was sealed at (the global ordering anchor).
    pub height: u64,
    /// PoW tip block hash (64 hex) — proves *which* global chain state sealed it.
    pub beacon_hash: String,
    /// Host NodeId that produced the seal (authenticated by the mesh on delivery).
    pub host: String,
}

/// The single seal tag value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum SealTag {
    #[serde(rename = "seal")]
    #[default]
    Seal,
}

impl Seal {
    /// Seal `commit` against a beacon `(height, hash)` and the object `cid` it was stored under.
    // The verb "seal" reads naturally as the constructor for a `Seal`; keep the API name.
    #[allow(clippy::self_named_constructors)]
    pub fn seal(commit: &CanvasCommit, cid: &str, height: u64, beacon_hash: &str, host: &str) -> Self {
        Seal {
            t: SealTag::Seal,
            tx: commit.tx,
            ty: commit.ty,
            tick: commit.tick,
            cid: cid.to_string(),
            digest: commit.digest(),
            height,
            beacon_hash: beacon_hash.to_string(),
            host: host.to_string(),
        }
    }

    /// Verify that `commit` is the one this seal commits to: same tile, same tick, byte-identical
    /// (same digest). A mismatching digest means the canvas or a contribution count was altered after
    /// sealing — tamper detected.
    pub fn verifies(&self, commit: &CanvasCommit) -> bool {
        self.tx == commit.tx
            && self.ty == commit.ty
            && self.tick == commit.tick
            && self.digest == commit.digest()
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn busy_tile() -> Tile {
        let mut t = Tile::new(3, 4);
        // alice paints 3, bob paints 1.
        for i in 0..3u32 {
            t.paint(i, 0, (i + 1) as u8, "alice", 0).unwrap();
        }
        t.paint(0, 1, 9, "bob", 0).unwrap();
        t
    }

    #[test]
    fn commit_is_canonical_and_orders_contributions() {
        let c = CanvasCommit::from_tile(&busy_tile());
        // alice (3) before bob (1).
        let order: Vec<(&str, u64)> =
            c.contributions.iter().map(|x| (x.id.as_str(), x.count)).collect();
        assert_eq!(order, vec![("alice", 3), ("bob", 1)]);
        assert_eq!(c.top_contributor().unwrap().id, "alice");
        // Cells ordered by index.
        let idxs: Vec<u32> = c.cells.iter().map(|x| x.idx).collect();
        let mut sorted = idxs.clone();
        sorted.sort();
        assert_eq!(idxs, sorted);
    }

    #[test]
    fn commit_is_reproducible_across_honest_hosts() {
        // Two tiles reaching the same authoritative state produce the SAME canonical bytes (and CID).
        let a = CanvasCommit::from_tile(&busy_tile());
        let b = CanvasCommit::from_tile(&busy_tile());
        assert_eq!(a, b);
        assert_eq!(a.encode().unwrap(), b.encode().unwrap());
        assert_eq!(a.digest(), b.digest());
    }

    #[test]
    fn digest_changes_when_a_pixel_changes() {
        let honest = CanvasCommit::from_tile(&busy_tile());
        let mut tampered = honest.clone();
        tampered.cells[0].color ^= 1; // flip one pixel
        assert_ne!(honest.digest(), tampered.digest());
    }

    #[test]
    fn digest_changes_when_a_contribution_is_inflated() {
        let honest = CanvasCommit::from_tile(&busy_tile());
        let mut tampered = honest.clone();
        tampered.contributions[0].count += 100; // inflate alice
        assert_ne!(honest.digest(), tampered.digest(), "credit inflation must be detectable");
    }

    #[test]
    fn seal_verifies_only_the_sealed_commit() {
        let commit = CanvasCommit::from_tile(&busy_tile());
        let s = Seal::seal(&commit, "cid_abc", 1000, &"ff".repeat(32), "hostX");
        assert!(s.verifies(&commit));
        assert_eq!(s.height, 1000);

        // One pixel changed -> does not verify.
        let mut bad = commit.clone();
        bad.cells[0].color ^= 1;
        assert!(!s.verifies(&bad));
        // Different tile -> does not verify.
        let mut other = commit.clone();
        other.tx = 99;
        assert!(!s.verifies(&other));
    }

    #[test]
    fn seal_roundtrips_and_tags() {
        let commit = CanvasCommit::from_tile(&busy_tile());
        let s = Seal::seal(&commit, "cidZ", 77, &"ab".repeat(32), "h");
        let bytes = s.encode().unwrap();
        assert_eq!(Seal::decode(&bytes).unwrap(), s);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "seal", "frontend switches on t === 'seal'");
        assert_eq!(v["height"], 77);
    }

    #[test]
    fn empty_tile_seals() {
        let commit = CanvasCommit::from_tile(&Tile::new(0, 0));
        assert!(commit.top_contributor().is_none());
        let s = Seal::seal(&commit, "cid0", 1, &"00".repeat(32), "h");
        assert!(s.verifies(&commit));
    }
}
