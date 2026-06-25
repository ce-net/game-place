//! game-place binary — host CE Place tiles over the mesh, or **place** a tile's authoritative cell
//! on the best mesh node. Connects to the local CE node (`http://127.0.0.1:8844`, the libp2p mesh).
//!
//! ```text
//! ce start                                  # the local node must be running
//! game-place host --tile 0,0                # host one tile here (authoritative single writer)
//! game-place host --tile 0,0 --tile 1,0     # host several tiles (shards) from one process
//! game-place place --tile 2,3 --image ce-net/game-place:latest
//!                                           # atlas-guided: pick the best host and deploy the cell
//! game-place owner --tile 2,3               # which node rendezvous-hash assigns this tile to
//! game-place nearest --tile 2,3             # the nearest live owner of this tile (client view)
//! ```

use anyhow::{anyhow, Result};
use ce_rs::{Amount, CeClient};
use clap::{Parser, Subcommand};
use game_place::{director, run_tile, TileConfig, TileId, DEFAULT_COOLDOWN_MS};

#[derive(Parser, Debug)]
#[command(name = "game-place", about = "Authoritative, distributed mesh backend for CE Place")]
struct Args {
    /// Override the local node base URL (defaults to the SDK's 127.0.0.1:8844).
    #[arg(long, env = "CE_BASE_URL", global = true)]
    base_url: Option<String>,

    #[command(subcommand)]
    cmd: Option<Cmd>,

    /// Back-compat: `game-place --tile 0,0` with no subcommand hosts the tile(s) locally.
    #[arg(long = "tile", global = true, value_parser = parse_tile)]
    tiles: Vec<TileId>,

    /// Authoritative tick rate (Hz). Used by `host`.
    #[arg(long, default_value_t = 10, global = true)]
    hz: u32,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Host one or more tiles locally (authoritative single-writer simulation runs in this process).
    Host {
        /// Tile(s) to host as `tx,ty`. Repeat to host several shards from one process.
        #[arg(long = "tile", value_parser = parse_tile, default_values_t = vec![TileId::new(0, 0)])]
        tiles: Vec<TileId>,
        /// Authoritative tick rate (Hz).
        #[arg(long, default_value_t = 10)]
        hz: u32,
        /// Per-identity paint cooldown (ms).
        #[arg(long, default_value_t = DEFAULT_COOLDOWN_MS)]
        cooldown_ms: u64,
    },
    /// DISTRIBUTION + LATENCY: pick the best mesh host (lowest latency, capable) and deploy the
    /// tile's authoritative cell there over the mesh.
    Place {
        /// Tile to place as `tx,ty`.
        #[arg(long, value_parser = parse_tile)]
        tile: TileId,
        /// Container image carrying the `game-place` binary to run as the cell.
        #[arg(long, default_value = "ce-net/game-place:latest")]
        image: String,
        /// How long the deployed cell should run (seconds).
        #[arg(long, default_value_t = 3600)]
        duration_secs: u64,
        /// Credits to fund the deploy with.
        #[arg(long, default_value_t = 100)]
        bid: u64,
        /// Optional CE capability token authorizing the deploy on the target host.
        #[arg(long)]
        grant: Option<String>,
    },
    /// CONCURRENCY: print the node that rendezvous-hash assigns this tile to (coordinator-free).
    Owner {
        #[arg(long, value_parser = parse_tile)]
        tile: TileId,
    },
    /// LATENCY (client view): print the nearest live owner of this tile.
    Nearest {
        #[arg(long, value_parser = parse_tile)]
        tile: TileId,
    },
}

/// Parse a `tx,ty` tile argument.
fn parse_tile(s: &str) -> Result<TileId, String> {
    let (a, b) = s.split_once(',').ok_or_else(|| format!("expected tx,ty, got `{s}`"))?;
    let tx = a.trim().parse().map_err(|_| format!("bad tx in `{s}`"))?;
    let ty = b.trim().parse().map_err(|_| format!("bad ty in `{s}`"))?;
    Ok(TileId::new(tx, ty))
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let ce = match &args.base_url {
        Some(url) => CeClient::new(url.clone()),
        None => CeClient::local(),
    };

    if !ce.health().await.unwrap_or(false) {
        return Err(anyhow!(
            "local CE node is not reachable at {} — start it with `ce start` first",
            ce.base_url()
        ));
    }

    match args.cmd {
        None => {
            let tiles = if args.tiles.is_empty() { vec![TileId::new(0, 0)] } else { args.tiles.clone() };
            host_tiles(&ce, tiles, args.hz, DEFAULT_COOLDOWN_MS).await
        }
        Some(Cmd::Host { tiles, hz, cooldown_ms }) => host_tiles(&ce, tiles, hz, cooldown_ms).await,
        Some(Cmd::Place { tile, image, duration_secs, bid, grant }) => {
            let host = director::choose_host(&ce, tile)
                .await?
                .ok_or_else(|| anyhow!("no capable host found in the atlas for tile {},{}", tile.tx, tile.ty))?;
            let job_id = director::deploy_tile_cell(
                &ce,
                &host,
                tile,
                &image,
                duration_secs,
                Amount::from_credits(bid),
                grant.as_deref(),
            )
            .await?;
            println!("placed tile {},{} on host {host} (job {job_id})", tile.tx, tile.ty);
            Ok(())
        }
        Some(Cmd::Owner { tile }) => {
            match director::tile_owner_node(&ce, tile).await? {
                Some(owner) => println!("tile {},{} -> shard owner {owner}", tile.tx, tile.ty),
                None => println!("tile {},{}: no capable host in the atlas", tile.tx, tile.ty),
            }
            Ok(())
        }
        Some(Cmd::Nearest { tile }) => {
            match director::nearest_tile_owner(&ce, tile).await? {
                Some(owner) => println!("tile {},{}: nearest live owner {owner}", tile.tx, tile.ty),
                None => println!("tile {},{}: no live owner advertising the tile", tile.tx, tile.ty),
            }
            Ok(())
        }
    }
}

/// Host every requested tile concurrently; ctrl-c shuts all of them down. Each tile runs its own
/// authoritative single-writer loop (an independent shard), replicates snapshots, and seals.
async fn host_tiles(ce: &CeClient, tiles: Vec<TileId>, hz: u32, cooldown_ms: u64) -> Result<()> {
    let shutdown = tokio_shutdown();
    let mut handles = Vec::new();
    for tile in tiles {
        let ce = ce.clone();
        let mut sd = shutdown.clone();
        handles.push(tokio::spawn(async move {
            let cfg = TileConfig { tile, hz, cooldown_ms, ..Default::default() };
            if let Err(e) = run_tile(&ce, cfg, async move { sd.changed().await.ok(); }).await {
                tracing::error!(tx = tile.tx, ty = tile.ty, error = %e, "tile exited with error");
            }
        }));
    }
    for h in handles {
        let _ = h.await;
    }
    Ok(())
}

/// A broadcast that fires once on ctrl-c, so every tile task can await its own receiver.
fn tokio_shutdown() -> tokio::sync::watch::Receiver<bool> {
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });
    rx
}
