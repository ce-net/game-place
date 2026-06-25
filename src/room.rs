//! Room glue: topic naming, the authenticated-message -> tile-paint pipeline, and tile -> wire
//! snapshot. Pure (no mesh I/O) so the whole `input -> authority -> snapshot` path is unit-tested.

use crate::canvas::{Reject, Tile};
use crate::shard::TileId;
use crate::wire::{CellView, ClientMsg, StateTag, TileState};

/// Topic naming. A tile is the shard unit; each tile's authoritative host owns a disjoint pair of
/// topics, so many tiles run across the mesh with no shared write state.
pub mod topics {
    use crate::shard::TileId;

    /// The game namespace (also the frontend's app id).
    pub const GAME: &str = "place";

    /// Input topic a client publishes paint intents on, for one tile.
    pub fn input(tile: TileId) -> String {
        format!("ce-game/{GAME}/{}/in", tile.shard_name())
    }

    /// State topic the tile's host broadcasts authoritative snapshots on.
    pub fn state(tile: TileId) -> String {
        format!("ce-game/{GAME}/{}/state", tile.shard_name())
    }

    /// DHT service name the tile's host advertises so clients can discover the live owner.
    pub fn service(tile: TileId) -> String {
        format!("ce-game/{GAME}/{}", tile.shard_name())
    }
}

/// Derive a stable, unspoofable hue (0..360) from a painter's NodeId. Matches the frontend's hash so
/// a client's locally-rendered color agrees with what every other client renders for that painter.
pub fn hue_for(node_id: &str) -> u32 {
    let mut h: u32 = 2166136261;
    for b in node_id.bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(16777619);
    }
    h % 360
}

/// The outcome of applying one client message to a tile — surfaced so the host loop can decide
/// whether to broadcast a fresh snapshot and (optionally) answer the painter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applied {
    /// A paint was accepted at this write sequence; the host should broadcast.
    Painted(u64),
    /// A paint was rejected (cooldown/bounds/etc.) — nothing changed.
    Rejected(Reject),
    /// A liveness ping (`Hello`): the painter should be counted live.
    Hello,
    /// A `Bye`: drop the painter's liveness.
    Bye,
}

/// Apply one authenticated client message from `from` (the verified sender NodeId) to `tile`, under
/// the given `cooldown_ms`. Identity is taken from `from`, never the payload, so a client cannot
/// paint as another or evade its own cooldown.
pub fn apply_client_msg(tile: &mut Tile, from: &str, msg: ClientMsg, cooldown_ms: u64) -> Applied {
    match msg {
        ClientMsg::Hello => Applied::Hello,
        ClientMsg::Bye => Applied::Bye,
        ClientMsg::Paint { x, y, color } => match tile.paint(x, y, color, from, cooldown_ms) {
            Ok(seq) => Applied::Painted(seq),
            Err(r) => Applied::Rejected(r),
        },
    }
}

/// Build the wire snapshot for a tile's current authoritative state.
pub fn build_snapshot(tile: &Tile, host: &str, painters: u32, now_ms: u64) -> TileState {
    let cells = tile
        .ordered_cells()
        .into_iter()
        .map(|(x, y, c, by, seq)| CellView { x, y, c, by: by.to_string(), seq })
        .collect();
    TileState {
        tag: StateTag::Tile,
        host: host.to_string(),
        tx: tile.tx,
        ty: tile.ty,
        tick: tile.tick,
        cells,
        painters,
        ts: now_ms,
    }
}

/// Convenience: the [`TileId`] a tile struct represents.
pub fn tile_id(tile: &Tile) -> TileId {
    TileId::new(tile.tx, tile.ty)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_names_are_tile_keyed_and_distinct() {
        let a = TileId::new(1, 2);
        let b = TileId::new(2, 1);
        assert_eq!(topics::input(a), "ce-game/place/t1_2/in");
        assert_eq!(topics::state(a), "ce-game/place/t1_2/state");
        assert_eq!(topics::service(a), "ce-game/place/t1_2");
        assert_ne!(topics::input(a), topics::input(b));
    }

    #[test]
    fn hue_is_stable_and_bounded() {
        let a = hue_for("deadbeef");
        assert_eq!(a, hue_for("deadbeef"));
        assert!(a < 360);
        assert_ne!(hue_for("aaaa"), hue_for("bbbb"));
    }

    #[test]
    fn apply_paint_uses_authenticated_identity() {
        let mut t = Tile::new(0, 0);
        // The payload carries no id; identity is the `from` arg.
        let r = apply_client_msg(&mut t, "alice", ClientMsg::Paint { x: 1, y: 1, color: 4 }, 1000);
        assert_eq!(r, Applied::Painted(0));
        assert_eq!(t.get(1, 1).unwrap().by, "alice");
        // Immediately again -> cooldown rejection (single authority, can't be raced).
        let r2 = apply_client_msg(&mut t, "alice", ClientMsg::Paint { x: 2, y: 2, color: 5 }, 1000);
        assert!(matches!(r2, Applied::Rejected(Reject::Cooldown(_))));
    }

    #[test]
    fn hello_and_bye_do_not_paint() {
        let mut t = Tile::new(0, 0);
        assert_eq!(apply_client_msg(&mut t, "a", ClientMsg::Hello, 0), Applied::Hello);
        assert_eq!(apply_client_msg(&mut t, "a", ClientMsg::Bye, 0), Applied::Bye);
        assert_eq!(t.painted(), 0);
    }

    #[test]
    fn snapshot_reflects_authority_and_is_ordered() {
        let mut t = Tile::new(3, 4);
        apply_client_msg(&mut t, "z", ClientMsg::Paint { x: 5, y: 1, color: 2 }, 0);
        apply_client_msg(&mut t, "a", ClientMsg::Paint { x: 0, y: 0, color: 9 }, 0);
        let snap = build_snapshot(&t, "hostX", 2, 777);
        assert_eq!(snap.host, "hostX");
        assert_eq!(snap.tx, 3);
        assert_eq!(snap.ty, 4);
        assert_eq!(snap.painters, 2);
        assert_eq!(snap.ts, 777);
        // Deterministic order: (0,0) before (5,1).
        let coords: Vec<(u32, u32)> = snap.cells.iter().map(|c| (c.x, c.y)).collect();
        assert_eq!(coords, vec![(0, 0), (5, 1)]);
    }
}
