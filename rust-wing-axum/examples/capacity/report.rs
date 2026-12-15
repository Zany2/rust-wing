use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub(super) struct Snapshot {
    pub(super) process_id: u32,
    pub(super) os: String,
    pub(super) arch: String,
    pub(super) build_profile: String,
    pub(super) crate_version: String,
    pub(super) logical_cpus: Option<usize>,
    pub(super) config: serde_json::Value,
    pub(super) stats: serde_json::Value,
    pub(super) resources: Option<ProcessResources>,
    pub(super) resource_error: Option<String>,
}

#[derive(Serialize)]
pub(super) struct Measurement {
    pub(super) phase: String,
    pub(super) elapsed_seconds: f64,
    pub(super) snapshot: Snapshot,
}

// Server process resources, never load-generator resources 服务端进程资源，不包含负载生成器资源
#[derive(Serialize, Deserialize)]
pub(super) struct ProcessResources {
    cpu_seconds: f64,
    rss_bytes: u64,
    peak_rss_bytes: u64,
}

// Nearest-rank percentiles of successful observations; empty samples stay null 成功观测的最近秩百分位数，空样本保持 null
#[derive(Serialize)]
pub(super) struct Distribution {
    pub(super) count: usize,
    min_us: Option<u64>,
    p50_us: Option<u64>,
    p95_us: Option<u64>,
    p99_us: Option<u64>,
    max_us: Option<u64>,
}

impl Distribution {
    pub(super) fn from_samples(mut samples: Vec<u64>) -> Self {
        samples.sort_unstable();
        let percentile = |rank: usize| {
            if samples.is_empty() {
                None
            } else {
                Some(samples[(samples.len() * rank).div_ceil(100) - 1])
            }
        };
        Self {
            count: samples.len(),
            min_us: samples.first().copied(),
            p50_us: percentile(50),
            p95_us: percentile(95),
            p99_us: percentile(99),
            max_us: samples.last().copied(),
        }
    }
}

#[cfg(windows)]
pub(super) fn process_resources() -> Result<ProcessResources, String> {
    use std::os::windows::process::CommandExt;
    // Query a numeric PID in a hidden helper outside the async executor 在异步执行器外通过隐藏辅助进程查询数值 PID
    let script = format!(
        "$p = Get-Process -Id {}; [PSCustomObject]@{{cpu_seconds=$p.CPU;rss_bytes=$p.WorkingSet64;peak_rss_bytes=$p.PeakWorkingSet64}} | ConvertTo-Json -Compress",
        std::process::id()
    );
    let output = std::process::Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", &script])
        .creation_flags(0x08000000)
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err("PowerShell process sampling failed".into());
    }
    serde_json::from_slice(&output.stdout).map_err(|error| error.to_string())
}

#[cfg(target_os = "linux")]
pub(super) fn process_resources() -> Result<ProcessResources, String> {
    let read = |path| std::fs::read_to_string(path).map_err(|error| error.to_string());
    let stat = read("/proc/self/stat")?;
    let status = read("/proc/self/status")?;
    let output = std::process::Command::new("getconf")
        .arg("CLK_TCK")
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err("getconf CLK_TCK failed".into());
    }
    let ticks: f64 = std::str::from_utf8(&output.stdout)
        .map_err(|error| error.to_string())?
        .trim()
        .parse::<f64>()
        .map_err(|error| error.to_string())?;
    if !ticks.is_finite() || ticks <= 0.0 {
        return Err("invalid CLK_TCK".into());
    }
    let fields: Vec<_> = stat
        .rsplit_once(") ")
        .ok_or("invalid /proc/self/stat")?
        .1
        .split_whitespace()
        .collect();
    let cpu = fields
        .get(11)
        .ok_or("missing utime")?
        .parse::<u64>()
        .map_err(|error| error.to_string())?
        + fields
            .get(12)
            .ok_or("missing stime")?
            .parse::<u64>()
            .map_err(|error| error.to_string())?;
    let bytes = |name: &str| -> Result<u64, String> {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.split_whitespace().next())
            .ok_or_else(|| format!("missing {name}"))?
            .parse::<u64>()
            .map(|kb| kb * 1024)
            .map_err(|error| error.to_string())
    };
    Ok(ProcessResources {
        cpu_seconds: cpu as f64 / ticks,
        rss_bytes: bytes("VmRSS:")?,
        peak_rss_bytes: bytes("VmHWM:")?,
    })
}

#[cfg(not(any(windows, target_os = "linux")))]
pub(super) fn process_resources() -> Result<ProcessResources, String> {
    Err("process resource sampling supports Windows and Linux".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_keep_empty_and_small_samples_honest() {
        let empty = Distribution::from_samples(Vec::new());
        assert_eq!(empty.count, 0);
        assert_eq!(empty.p99_us, None);
        let single = Distribution::from_samples(vec![42]);
        assert_eq!(single.p50_us, Some(42));
        assert_eq!(single.p99_us, Some(42));
        let ordered = Distribution::from_samples((1..=100).rev().collect());
        assert_eq!(ordered.p50_us, Some(50));
        assert_eq!(ordered.p95_us, Some(95));
        assert_eq!(ordered.p99_us, Some(99));
    }

    #[cfg(any(windows, target_os = "linux"))]
    #[test]
    fn native_resource_sample_is_available() {
        let sample = process_resources().unwrap();
        assert!(sample.cpu_seconds >= 0.0);
        assert!(sample.rss_bytes > 0);
        assert!(sample.peak_rss_bytes >= sample.rss_bytes);
    }
}
