//! The authoritative pixel-canvas simulation for one **tile** (a shard of the whole canvas).
//!
//! This is the deterministic core — no mesh I/O, fully unit-tested. A tile owns a `TILE x TILE`
//! square of cells. The host that owns a tile (by rendezvous hash, see [`crate::shard`]) runs this
//! as the **single authoritative writer** for that shard. That single-writer property is what gives
//! the two guarantees an r/place clone genuinely needs and a CRDT provably cannot:
//!
//! * **Per-pixel write ordering** — every accepted paint gets a strictly monotonic `seq`. A pixel's
//!   value is the highest-`seq` paint applied to it, so concurrent paints to the same cell resolve
//!   to one deterministic winner. There is never a "double-paint" ambiguity: the authority decides.
//!
//! * **Per-identity cooldown** — a paint from a NodeId is rejected if that identity painted more
//!   recently than `cooldown_ms`. Because one authority serializes every write to the tile, a client
//!   cannot beat the cooldown by racing two writes (a last-write-wins CRDT would happily accept
//!   both). The cooldown is enforced against the authoritative clock the host advances each tick.
//!
//! Players are CE **NodeIds**, delivered authenticated by the node, so `by` cannot be spoofed and
//! the cooldown cannot be evaded by claiming someone else's identity.
//!
//! The canvas is intentionally tiny per tile so many tiles spread across many hosts — that is the
//! distribution/concurrency story: paint your corner of the world on the node nearest you.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

/// Cells per side of one tile. The whole canvas is `tiles_per_side * TILE` cells wide.
/// Kept small so a busy canvas shards into many independent authoritative cells.
pub const TILE: u32 = 16;

/// Number of palette colors. Paints carry a palette index (0..PALETTE_LEN); an out-of-range index
/// is rejected, so the wire can never inject an arbitrary color and the snapshot stays compact.
pub const PALETTE_LEN: u8 = 32;

/// An accepted, ordered paint of one cell within a tile. Local coordinates (0..TILE).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pixel {
    /// Palette color index (0..PALETTE_LEN).
    pub color: u8,
    /// Authenticated NodeId of the painter (hex). Unspoofable — the node verifies the sender.
    pub by: String,
    /// Monotonic write sequence assigned by the authority. Higher seq = more recent = winner.
    pub seq: u64,
    /// Authoritative tick at which the paint was accepted (for display / audit).
    pub at_tick: u64,
}

/// Why a paint was not accepted. Surfaced so the host can answer the painter precisely (and so the
/// tests can assert the exact rule that fired).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    /// The cell is outside this tile's local bounds.
    OutOfBounds,
    /// The color index is >= [`PALETTE_LEN`].
    BadColor,
    /// The identity is still on cooldown; the value is the remaining milliseconds.
    Cooldown(u64),
    /// The cell already holds exactly this color from this painter (a no-op repaint).
    NoOp,
}

/// The authoritative state of one tile: its pixels, the global write counter, and per-identity
/// last-paint times for cooldown enforcement. Deterministic: equal states evolve identically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Tile {
    /// Tile coordinates within the whole canvas grid (which `TILE x TILE` block this is).
    pub tx: u32,
    pub ty: u32,
    /// Authoritative clock in milliseconds — advanced by [`Tile::advance`] every tick. The cooldown
    /// is measured against this, not wall-clock, so it is reproducible across hosts and in tests.
    pub now_ms: u64,
    /// Authoritative tick counter.
    pub tick: u64,
    /// The next write sequence to assign. Strictly increasing across every accepted paint.
    pub next_seq: u64,
    /// Painted cells, keyed by local index `y * TILE + x`. Absent = never painted (background).
    pub pixels: HashMap<u32, Pixel>,
    /// Per-identity last-accepted-paint time (ms on the authoritative clock), for cooldown.
    pub last_paint_ms: HashMap<String, u64>,
    /// Count of paints accepted from each identity — the substrate for a per-tile contribution
    /// score that the consensus layer can seal against the chain.
    pub contributions: HashMap<String, u64>,
}

/// Local cell index within a tile from `(x, y)` in `0..TILE`.
#[inline]
pub fn cell_index(x: u32, y: u32) -> u32 {
    y * TILE + x
}

impl Tile {
    /// A fresh, empty tile at grid position `(tx, ty)`.
    pub fn new(tx: u32, ty: u32) -> Self {
        Tile { tx, ty, ..Default::default() }
    }

    /// Advance the authoritative clock by `dt_ms`. Called once per tick by the host loop so the
    /// cooldown drains deterministically (no dependence on wall-clock between hosts).
    pub fn advance(&mut self, dt_ms: u64) {
        self.now_ms = self.now_ms.saturating_add(dt_ms);
        self.tick = self.tick.saturating_add(1);
    }

    /// Milliseconds remaining on `by`'s cooldown given a `cooldown_ms` policy, or 0 if ready.
    pub fn cooldown_remaining(&self, by: &str, cooldown_ms: u64) -> u64 {
        match self.last_paint_ms.get(by) {
            Some(&last) => {
                let elapsed = self.now_ms.saturating_sub(last);
                cooldown_ms.saturating_sub(elapsed)
            }
            None => 0,
        }
    }

    /// Try to paint local cell `(x, y)` `color` on behalf of authenticated identity `by`, enforcing
    /// **bounds**, **palette**, **per-identity cooldown**, and **per-pixel write ordering**.
    ///
    /// On success the cell takes a new [`Pixel`] with a fresh monotonic `seq`, the identity's
    /// cooldown is armed, and the returned `Ok(seq)` is the assigned order. On failure nothing
    /// mutates and the precise [`Reject`] reason is returned — the single-writer authority is the
    /// sole arbiter, so two racing paints from one identity cannot both win the cooldown.
    pub fn paint(
        &mut self,
        x: u32,
        y: u32,
        color: u8,
        by: &str,
        cooldown_ms: u64,
    ) -> Result<u64, Reject> {
        if x >= TILE || y >= TILE {
            return Err(Reject::OutOfBounds);
        }
        if color >= PALETTE_LEN {
            return Err(Reject::BadColor);
        }
        let remaining = self.cooldown_remaining(by, cooldown_ms);
        if remaining > 0 {
            return Err(Reject::Cooldown(remaining));
        }
        let idx = cell_index(x, y);
        if let Some(existing) = self.pixels.get(&idx)
            && existing.color == color
            && existing.by == by
        {
            return Err(Reject::NoOp);
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.pixels.insert(
            idx,
            Pixel { color, by: by.to_string(), seq, at_tick: self.tick },
        );
        self.last_paint_ms.insert(by.to_string(), self.now_ms);
        *self.contributions.entry(by.to_string()).or_insert(0) += 1;
        Ok(seq)
    }

    /// Read a cell's current pixel, if painted.
    pub fn get(&self, x: u32, y: u32) -> Option<&Pixel> {
        if x >= TILE || y >= TILE {
            return None;
        }
        self.pixels.get(&cell_index(x, y))
    }

    /// Number of painted cells in this tile.
    pub fn painted(&self) -> usize {
        self.pixels.len()
    }

    /// Painted cells as `(x, y, color, by, seq)` in deterministic index order — used to build wire
    /// snapshots and the canonical sealed canvas. Sorting by index keeps the bytes reproducible so
    /// two honest hosts of the same tile produce the same snapshot/CID.
    pub fn ordered_cells(&self) -> Vec<(u32, u32, u8, &str, u64)> {
        let mut out: Vec<(u32, &Pixel)> = self.pixels.iter().map(|(&i, p)| (i, p)).collect();
        out.sort_by_key(|(i, _)| *i);
        out.into_iter()
            .map(|(i, p)| (i % TILE, i / TILE, p.color, p.by.as_str(), p.seq))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paint_writes_and_assigns_monotonic_seq() {
        let mut t = Tile::new(0, 0);
        let s0 = t.paint(1, 2, 5, "alice", 1000).unwrap();
        let s1 = t.paint(3, 4, 6, "bob", 1000).unwrap();
        assert_eq!(s0, 0);
        assert_eq!(s1, 1);
        assert!(s1 > s0, "seq is strictly monotonic across accepted paints");
        assert_eq!(t.get(1, 2).unwrap().color, 5);
        assert_eq!(t.get(1, 2).unwrap().by, "alice");
        assert_eq!(t.painted(), 2);
    }

    #[test]
    fn last_write_by_higher_seq_wins_a_contested_cell() {
        // Two identities paint the SAME cell. The authority serializes them; the second accepted
        // paint has the higher seq and is the deterministic winner. No double-paint ambiguity.
        let mut t = Tile::new(0, 0);
        let a = t.paint(7, 7, 1, "alice", 0).unwrap();
        let b = t.paint(7, 7, 2, "bob", 0).unwrap();
        assert!(b > a);
        let px = t.get(7, 7).unwrap();
        assert_eq!(px.color, 2, "highest-seq paint wins the cell");
        assert_eq!(px.by, "bob");
        assert_eq!(px.seq, b);
    }

    #[test]
    fn cooldown_blocks_a_second_paint_from_the_same_identity() {
        let mut t = Tile::new(0, 0);
        assert!(t.paint(0, 0, 1, "alice", 900).is_ok());
        // Immediately again: still on cooldown. The single authority cannot be raced.
        match t.paint(1, 1, 2, "alice", 900) {
            Err(Reject::Cooldown(rem)) => assert_eq!(rem, 900),
            other => panic!("expected cooldown, got {other:?}"),
        }
        // A DIFFERENT identity is unaffected (cooldown is per-identity).
        assert!(t.paint(1, 1, 2, "bob", 900).is_ok());
        // After enough authoritative time passes, alice can paint again.
        t.advance(900);
        assert!(t.paint(2, 2, 3, "alice", 900).is_ok());
    }

    #[test]
    fn cooldown_remaining_drains_with_the_authoritative_clock() {
        let mut t = Tile::new(0, 0);
        t.paint(0, 0, 1, "alice", 1000).unwrap();
        assert_eq!(t.cooldown_remaining("alice", 1000), 1000);
        t.advance(400);
        assert_eq!(t.cooldown_remaining("alice", 1000), 600);
        t.advance(600);
        assert_eq!(t.cooldown_remaining("alice", 1000), 0);
        // Unknown identity is always ready.
        assert_eq!(t.cooldown_remaining("never", 1000), 0);
    }

    #[test]
    fn rejects_out_of_bounds_and_bad_color() {
        let mut t = Tile::new(0, 0);
        assert_eq!(t.paint(TILE, 0, 0, "a", 0), Err(Reject::OutOfBounds));
        assert_eq!(t.paint(0, TILE, 0, "a", 0), Err(Reject::OutOfBounds));
        assert_eq!(t.paint(0, 0, PALETTE_LEN, "a", 0), Err(Reject::BadColor));
        assert_eq!(t.painted(), 0, "no rejected paint mutates state");
        assert_eq!(t.next_seq, 0, "rejected paints do not consume a sequence number");
    }

    #[test]
    fn repaint_same_color_by_same_identity_is_a_noop() {
        let mut t = Tile::new(0, 0);
        t.paint(5, 5, 9, "alice", 0).unwrap();
        assert_eq!(t.paint(5, 5, 9, "alice", 0), Err(Reject::NoOp));
        // But a different color is a real write.
        assert!(t.paint(5, 5, 10, "alice", 0).is_ok());
    }

    #[test]
    fn contributions_track_accepted_paints_only() {
        let mut t = Tile::new(0, 0);
        t.paint(0, 0, 1, "alice", 0).unwrap();
        t.paint(1, 0, 2, "alice", 0).unwrap();
        let _ = t.paint(0, 0, 99, "alice", 0); // rejected: bad color
        assert_eq!(*t.contributions.get("alice").unwrap(), 2);
    }

    #[test]
    fn ordered_cells_is_deterministic() {
        let mut t = Tile::new(2, 3);
        t.paint(5, 1, 4, "z", 0).unwrap();
        t.paint(0, 0, 7, "a", 0).unwrap();
        t.paint(2, 0, 9, "m", 0).unwrap();
        let cells = t.ordered_cells();
        // Sorted by local index y*TILE+x: (0,0) then (2,0) then (5,1).
        let coords: Vec<(u32, u32)> = cells.iter().map(|c| (c.0, c.1)).collect();
        assert_eq!(coords, vec![(0, 0), (2, 0), (5, 1)]);
    }
}
