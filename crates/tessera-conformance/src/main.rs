//! `tessera-conformance`: run the conformance kit (E8) against configured connections.
//!
//! ```text
//! tessera-conformance --conn local-fs
//! tessera-conformance --all --out experiments/E8-opendal-fitness/results
//! ```

use std::path::PathBuf;

use clap::Parser;
use tessera_conformance::{KitOptions, Outcome, run_kit, to_markdown};
use tessera_connector::{Connection, ConnectionsFile};

#[derive(Parser)]
#[command(about = "Tessera connector conformance kit (Phase 0, E8)")]
struct Args {
    /// Connections file (see connections.example.toml).
    #[arg(
        long,
        default_value = "connections.local.toml",
        env = "TESSERA_CONNECTIONS"
    )]
    connections: PathBuf,
    /// Connection name(s) to test.
    #[arg(long = "conn")]
    conns: Vec<String>,
    /// Test every connection in the file.
    #[arg(long)]
    all: bool,
    /// Directory for JSON reports.
    #[arg(long, default_value = "experiments/E8-opendal-fitness/results")]
    out: PathBuf,
    /// Key prefix (under the connection root) for test objects.
    #[arg(long, default_value = "tessera-conformance")]
    prefix: String,
    /// Keep test objects instead of deleting them.
    #[arg(long)]
    keep: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();
    let args = Args::parse();
    let file = ConnectionsFile::load(&args.connections)?;
    let names: Vec<String> = if args.all {
        for (name, reason) in &file.unavailable {
            eprintln!("skipping {name}: {reason}");
        }
        file.connections.keys().cloned().collect()
    } else {
        args.conns.clone()
    };
    anyhow::ensure!(!names.is_empty(), "pass --conn <name> or --all");
    std::fs::create_dir_all(&args.out)?;

    let opts = KitOptions {
        prefix: args.prefix.clone(),
        keep: args.keep,
        ..Default::default()
    };
    let mut any_fail = false;
    for name in names {
        let cfg = file.get(&name)?.clone();
        let conn = match Connection::open(&name, cfg) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("## {name}: could not open connection: {e}\n");
                any_fail = true;
                continue;
            }
        };
        eprintln!("running kit on {name} ({}) ...", conn.scheme());
        let report = run_kit(&conn, &opts).await;
        println!("{}", to_markdown(&report));
        any_fail |= report.count(Outcome::Fail) > 0;
        let path = args.out.join(format!("{name}-{}.json", report.run_id));
        std::fs::write(&path, serde_json::to_vec_pretty(&report)?)?;
        eprintln!("report: {}\n", path.display());
    }
    if any_fail {
        eprintln!("some checks failed; failures are findings for E8, see the reports");
    }
    Ok(())
}
