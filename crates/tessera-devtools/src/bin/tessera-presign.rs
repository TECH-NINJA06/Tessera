//! `tessera-presign`: presigned GET/PUT URLs for one object in the S3 bucket from
//! `secrets.local.env` (S3_BUCKET, S3_REGION, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY).
//! Used to hand a benchmark instance its inputs and a place for its results without
//! giving it credentials. The URL is written to `--out` (never printed: it is a
//! bearer credential until it expires).
//!
//! ```text
//! tessera-presign put tessera/bench/run1/results.tgz --expires-min 240 --out put.url
//! ```

use std::time::Duration;

use clap::Parser;
use tessera_connector::config::{SECRETS_FILE, Secrets};
use tessera_connector::opendal::Operator;

#[derive(Parser)]
struct Args {
    /// `get` or `put`.
    method: String,
    /// Object path from the bucket root (must be under the IAM user's prefix).
    path: String,
    #[arg(long, default_value_t = 240)]
    expires_min: u64,
    #[arg(long)]
    out: std::path::PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let s = Secrets::load(SECRETS_FILE)?;
    let need = |k: &str| s.get(k).ok_or_else(|| anyhow::anyhow!("{k} is not set in {SECRETS_FILE}"));
    let op = Operator::via_iter(
        "s3",
        [
            ("bucket".to_string(), need("S3_BUCKET")?),
            ("region".to_string(), need("S3_REGION")?),
            ("access_key_id".to_string(), need("S3_ACCESS_KEY_ID")?),
            ("secret_access_key".to_string(), need("S3_SECRET_ACCESS_KEY")?),
            ("root".to_string(), "/".to_string()),
            ("disable_config_load".to_string(), "true".to_string()),
            ("disable_ec2_metadata".to_string(), "true".to_string()),
        ],
    )?;
    let ttl = Duration::from_secs(args.expires_min * 60);
    let req = match args.method.as_str() {
        "get" => op.presign_read(&args.path, ttl).await?,
        "put" => op.presign_write(&args.path, ttl).await?,
        other => anyhow::bail!("method must be get or put, not {other:?}"),
    };
    std::fs::write(&args.out, req.uri().to_string())?;
    println!("{} URL for {} written to {} (valid {} min)", args.method, args.path, args.out.display(), args.expires_min);
    Ok(())
}
