//! Running ffmpeg for a job.

use std::path::Path;
use std::time::{Duration, Instant};

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("could not start {0}: {1}")]
    Spawn(String, std::io::Error),
    #[error("ffmpeg timed out after {0:?}")]
    Timeout(Duration),
    #[error("ffmpeg exited with {code:?}: {stderr}")]
    Failed { code: Option<i32>, stderr: String },
}

#[derive(Debug, Clone)]
pub struct RunStats {
    pub wall: Duration,
}

pub async fn run_ffmpeg(
    bin: &str,
    args: &[String],
    cwd: &Path,
    timeout: Duration,
) -> Result<RunStats, RunError> {
    let started = Instant::now();
    let child = tokio::process::Command::new(bin)
        .args(args)
        .current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| RunError::Spawn(bin.to_string(), e))?;
    let out = tokio::time::timeout(timeout, child.wait_with_output())
        .await
        .map_err(|_| RunError::Timeout(timeout))?
        .map_err(|e| RunError::Spawn(bin.to_string(), e))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let tail: Vec<&str> = stderr.lines().filter(|l| !l.trim().is_empty()).collect();
        let tail = tail[tail.len().saturating_sub(5)..].join("; ");
        return Err(RunError::Failed {
            code: out.status.code(),
            stderr: tail,
        });
    }
    Ok(RunStats {
        wall: started.elapsed(),
    })
}
