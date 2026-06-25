//! JSON wire types exchanged between the browser client and a tile's authoritative host over the
//! mesh (gossipsub pubsub via the local node). Two directions:
//!
//! * client -> host on `ce-game/place/<tile>/in`: [`ClientMsg`] (a paint intent or hello/bye).
//! * host -> all on `ce-game/place/<tile>/state`: a [`TileState`] snapshot of the tile.
//!
//! The wire **never carries the painter's id**: the node delivers the authenticated sender NodeId
//! with every message, so the host trusts identity from the mesh, not the payload. A client cannot
//! paint as someone else or dodge its own cooldown by claiming another id.

use serde::{Deserialize, Serialize};

/// A message a client publishes to a tile's input topic. Tagged by `t` so the host can switch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum ClientMsg {
    /// "I'm here" — lets the host count live painters and re-send a snapshot to a new joiner.
    #[serde(rename = "hello")]
    Hello,
    /// Paint local cell `(x, y)` in this tile with palette index `color`.
    #[serde(rename = "paint")]
    Paint { x: u32, y: u32, color: u8 },
    /// Leaving — drop my liveness.
    #[serde(rename = "bye")]
    Bye,
}

impl ClientMsg {
    /// Decode from raw payload bytes (the node carries payloads hex-encoded; the SDK decodes the hex,
    /// these are the resulting bytes).
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// Encode to raw payload bytes.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }
}

/// One painted cell in a wire snapshot. Local tile coordinates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CellView {
    pub x: u32,
    pub y: u32,
    /// Palette index.
    pub c: u8,
    /// Painter NodeId (hex) — authenticated; the client derives the painter's hue from it.
    pub by: String,
    /// Write sequence the authority assigned (so a client can ignore stale out-of-order frames).
    pub seq: u64,
}

/// The authoritative snapshot of one tile that the host broadcasts. Tagged `t:"tile"` so the
/// frontend can switch on the frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TileState {
    #[serde(rename = "t")]
    pub tag: StateTag,
    /// Host NodeId that produced this snapshot (the tile's current authority).
    pub host: String,
    /// Tile coordinates within the canvas grid.
    pub tx: u32,
    pub ty: u32,
    /// Authoritative tick.
    pub tick: u64,
    /// All painted cells (deterministic order). A tile is `TILE x TILE` so this stays small.
    pub cells: Vec<CellView>,
    /// Number of live painters the host has seen recently (for the "N painting" indicator).
    pub painters: u32,
    /// Host wall-clock ms, so a client can estimate RTT to the authority.
    pub ts: u64,
}

/// The single state-frame tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum StateTag {
    #[serde(rename = "tile")]
    #[default]
    Tile,
}

impl TileState {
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

    #[test]
    fn client_msg_roundtrips_and_tags() {
        for m in [
            ClientMsg::Hello,
            ClientMsg::Paint { x: 3, y: 4, color: 7 },
            ClientMsg::Bye,
        ] {
            let bytes = m.encode().unwrap();
            assert_eq!(ClientMsg::decode(&bytes).unwrap(), m);
        }
        // Tag is what the frontend emits/switches on.
        let v: serde_json::Value =
            serde_json::from_slice(&ClientMsg::Paint { x: 1, y: 2, color: 0 }.encode().unwrap()).unwrap();
        assert_eq!(v["t"], "paint");
        assert_eq!(v["x"], 1);
    }

    #[test]
    fn tile_state_roundtrips() {
        let s = TileState {
            tag: StateTag::Tile,
            host: "hostX".into(),
            tx: 1,
            ty: 2,
            tick: 9,
            cells: vec![CellView { x: 0, y: 0, c: 3, by: "alice".into(), seq: 0 }],
            painters: 4,
            ts: 123,
        };
        let bytes = s.encode().unwrap();
        assert_eq!(TileState::decode(&bytes).unwrap(), s);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "tile", "frontend switches on t === 'tile'");
    }
}
