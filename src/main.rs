use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const VERSION: &str = env!("CARGO_PKG_VERSION");

fn main() {
    let args: Vec<String> = env::args().collect();

    match args.get(1).map(String::as_str) {
        Some("--check") => {
            if let Err(error) = run_check() {
                eprintln!("[FAIL] {error}");
                std::process::exit(1);
            }
        }
        Some("--version") | Some("-V") => {
            println!("video-worker {VERSION}");
        }
        Some("--help") | Some("-h") => {
            print_help();
        }
        Some(other) => {
            eprintln!("unknown argument: {other}");
            print_help();
            std::process::exit(2);
        }
        None => run_idle(),
    }
}

fn print_help() {
    println!("video-worker {VERSION}");
    println!();
    println!("Usage:");
    println!("  video-worker --check     Validate Milestone 0 EC2 readiness");
    println!("  video-worker --version   Print version");
    println!("  video-worker             Idle placeholder until worker milestones are implemented");
}

fn run_idle() -> ! {
    eprintln!("video-worker runtime is not implemented yet; Milestone 0 placeholder is idling");
    loop {
        thread::sleep(Duration::from_secs(3600));
    }
}

fn run_check() -> Result<(), String> {
    let mut failures = Vec::new();

    step(
        "required environment",
        || check_required_env(),
        &mut failures,
    );
    step("work directory", || check_work_dir(), &mut failures);
    step("minimum free disk", || check_disk_space(), &mut failures);
    step("ffmpeg", || check_ffmpeg(), &mut failures);
    step("ffprobe", || check_ffprobe(), &mut failures);
    step(
        "postgres tcp",
        || check_tcp_url("DATABASE_URL", 5432),
        &mut failures,
    );
    step(
        "redis tcp",
        || check_tcp_url("REDIS_URL", 6379),
        &mut failures,
    );
    step("aws identity", || check_aws_identity(), &mut failures);
    step("s3 access", || check_s3_access(), &mut failures);

    if failures.is_empty() {
        println!("[OK] video-worker Milestone 0 readiness passed");
        Ok(())
    } else {
        Err(format!(
            "{} check(s) failed:\n{}",
            failures.len(),
            failures
                .iter()
                .map(|failure| format!("  - {failure}"))
                .collect::<Vec<_>>()
                .join("\n")
        ))
    }
}

fn step<F>(label: &str, check: F, failures: &mut Vec<String>)
where
    F: FnOnce() -> Result<(), String>,
{
    match check() {
        Ok(()) => println!("[OK] {label}"),
        Err(error) => {
            println!("[FAIL] {label}: {error}");
            failures.push(format!("{label}: {error}"));
        }
    }
}

fn check_required_env() -> Result<(), String> {
    let required = [
        "DATABASE_URL",
        "REDIS_URL",
        "WORKER_ID",
        "ALLOWED_RAW_PREFIX",
        "OUTPUT_PREFIX_BASE",
        "WORK_DIR",
    ];

    let missing: Vec<&str> = required
        .iter()
        .copied()
        .filter(|name| {
            env::var(name)
                .map(|value| value.trim().is_empty())
                .unwrap_or(true)
        })
        .collect();

    if !missing.is_empty() {
        return Err(format!("missing or empty: {}", missing.join(", ")));
    }

    let mut missing_groups = Vec::new();
    if resolve_region().is_err() {
        missing_groups.push("AWS_REGION or AWS_S3_REGION_NAME");
    }
    if resolve_bucket("ALLOWED_RAW_BUCKET").is_err() {
        missing_groups.push("ALLOWED_RAW_BUCKET or AWS_STORAGE_BUCKET_NAME");
    }
    if resolve_bucket("OUTPUT_BUCKET").is_err() {
        missing_groups.push("OUTPUT_BUCKET or AWS_STORAGE_BUCKET_NAME");
    }

    if missing_groups.is_empty() {
        Ok(())
    } else {
        Err(format!("missing or empty: {}", missing_groups.join(", ")))
    }
}

fn check_work_dir() -> Result<(), String> {
    let work_dir = env_path("WORK_DIR")?;
    let metadata = fs::metadata(&work_dir)
        .map_err(|error| format!("cannot stat {}: {error}", work_dir.display()))?;

    if !metadata.is_dir() {
        return Err(format!("{} is not a directory", work_dir.display()));
    }

    let probe_path = work_dir.join(format!(
        ".video-worker-check-{}-{}",
        std::process::id(),
        now_millis()
    ));

    let write_result = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe_path)
        .and_then(|mut file| file.write_all(b"ok"));

    match write_result {
        Ok(()) => {
            let _ = fs::remove_file(&probe_path);
            Ok(())
        }
        Err(error) => Err(format!("not writable: {error}")),
    }
}

fn check_disk_space() -> Result<(), String> {
    let work_dir = env_path("WORK_DIR")?;
    let min_free_mb = env::var("MIN_FREE_DISK_MB")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(2048);

    let output = Command::new("df")
        .arg("-Pm")
        .arg(&work_dir)
        .output()
        .map_err(|error| format!("failed to run df: {error}"))?;

    if !output.status.success() {
        return Err(format!("df failed: {}", output_text(&output)));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let available_mb = stdout
        .lines()
        .nth(1)
        .and_then(|line| line.split_whitespace().nth(3))
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| format!("could not parse df output: {stdout}"))?;

    if available_mb < min_free_mb {
        Err(format!(
            "{available_mb} MB free, requires at least {min_free_mb} MB"
        ))
    } else {
        Ok(())
    }
}

fn check_ffmpeg() -> Result<(), String> {
    let ffmpeg = env::var("FFMPEG_PATH").unwrap_or_else(|_| "ffmpeg".to_string());
    let av1_encoder = env::var("AV1_ENCODER").unwrap_or_else(|_| "libsvtav1".to_string());

    command_success(&ffmpeg, &["-version"])?;

    let encoders = command_stdout(&ffmpeg, &["-hide_banner", "-encoders"])?;
    require_token(&encoders, "libx264", "libx264 encoder missing")?;
    require_token(
        &encoders,
        &av1_encoder,
        &format!("configured AV1 encoder missing: {av1_encoder}"),
    )?;

    let muxers = command_stdout(&ffmpeg, &["-hide_banner", "-muxers"])?;
    require_token(&muxers, "hls", "HLS muxer missing")?;

    let hls_help = command_stdout(&ffmpeg, &["-hide_banner", "-h", "muxer=hls"])?;
    if !hls_help.contains("hls_segment_type") || !hls_help.contains("fmp4") {
        return Err("HLS fMP4 segment support missing".to_string());
    }

    Ok(())
}

fn check_ffprobe() -> Result<(), String> {
    let ffprobe = env::var("FFPROBE_PATH").unwrap_or_else(|_| "ffprobe".to_string());
    command_success(&ffprobe, &["-version"])
}

fn check_tcp_url(env_name: &str, default_port: u16) -> Result<(), String> {
    let url = env::var(env_name).map_err(|_| format!("{env_name} is missing"))?;
    let endpoint = parse_endpoint(&url, default_port)?;
    let addresses = endpoint
        .to_socket_addrs()
        .map_err(|error| format!("cannot resolve {endpoint}: {error}"))?;

    let timeout = Duration::from_secs(3);
    let mut last_error: Option<io::Error> = None;

    for address in addresses {
        match TcpStream::connect_timeout(&address, timeout) {
            Ok(_) => return Ok(()),
            Err(error) => last_error = Some(error),
        }
    }

    Err(format!(
        "cannot connect to {endpoint}: {}",
        last_error
            .map(|error| error.to_string())
            .unwrap_or_else(|| "no socket addresses resolved".to_string())
    ))
}

fn check_aws_identity() -> Result<(), String> {
    let region = resolve_region()?;
    command_success(
        "aws",
        &[
            "--region",
            &region,
            "sts",
            "get-caller-identity",
            "--output",
            "json",
        ],
    )
}

fn check_s3_access() -> Result<(), String> {
    let region = resolve_region()?;
    let raw_bucket = resolve_bucket("ALLOWED_RAW_BUCKET")?;
    let raw_prefix = required_env("ALLOWED_RAW_PREFIX")?;
    let output_bucket = resolve_bucket("OUTPUT_BUCKET")?;
    let output_prefix = required_env("OUTPUT_PREFIX_BASE")?;

    check_bucket_location(&region, &raw_bucket)?;
    check_bucket_location(&region, &output_bucket)?;
    check_prefix_list(&region, &raw_bucket, &raw_prefix)?;
    check_prefix_list(&region, &output_bucket, &output_prefix)?;

    Ok(())
}

fn check_bucket_location(region: &str, bucket: &str) -> Result<(), String> {
    command_success(
        "aws",
        &[
            "--region",
            region,
            "s3api",
            "get-bucket-location",
            "--bucket",
            bucket,
            "--output",
            "json",
        ],
    )
    .map_err(|error| format!("bucket location failed for {bucket}: {error}"))
}

fn check_prefix_list(region: &str, bucket: &str, prefix: &str) -> Result<(), String> {
    command_success(
        "aws",
        &[
            "--region",
            region,
            "s3api",
            "list-objects-v2",
            "--bucket",
            bucket,
            "--prefix",
            prefix,
            "--max-keys",
            "1",
            "--output",
            "json",
        ],
    )
    .map_err(|error| format!("prefix list failed for s3://{bucket}/{prefix}: {error}"))
}

fn command_success(program: &str, args: &[&str]) -> Result<(), String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .map_err(|error| format!("failed to run {program}: {error}"))?;

    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "{program} exited with {}: {}",
            output.status,
            output_text(&output)
        ))
    }
}

fn command_stdout(program: &str, args: &[&str]) -> Result<String, String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .map_err(|error| format!("failed to run {program}: {error}"))?;

    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(format!(
            "{program} exited with {}: {}",
            output.status,
            output_text(&output)
        ))
    }
}

fn require_token(haystack: &str, needle: &str, error: &str) -> Result<(), String> {
    if haystack
        .split(|character: char| character.is_whitespace() || character == '=' || character == ',')
        .any(|token| token == needle)
    {
        Ok(())
    } else {
        Err(error.to_string())
    }
}

fn parse_endpoint(url: &str, default_port: u16) -> Result<String, String> {
    let without_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    let without_credentials = without_scheme
        .rsplit_once('@')
        .map(|(_, rest)| rest)
        .unwrap_or(without_scheme);
    let authority = without_credentials
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .trim();

    if authority.is_empty() {
        return Err(format!("URL has no host: {url}"));
    }

    if authority.starts_with('[') {
        let end = authority
            .find(']')
            .ok_or_else(|| format!("invalid IPv6 host in URL: {url}"))?;
        let host = &authority[..=end];
        let port = authority[end + 1..]
            .strip_prefix(':')
            .filter(|value| !value.is_empty())
            .unwrap_or("");
        return Ok(if port.is_empty() {
            format!("{host}:{default_port}")
        } else {
            format!("{host}:{port}")
        });
    }

    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
            (host, port)
        }
        _ => (authority, ""),
    };

    if host.is_empty() {
        return Err(format!("URL has no host: {url}"));
    }

    if port.is_empty() {
        Ok(format!("{host}:{default_port}"))
    } else {
        Ok(format!("{host}:{port}"))
    }
}

fn env_path(name: &str) -> Result<PathBuf, String> {
    required_env(name).map(PathBuf::from)
}

fn resolve_region() -> Result<String, String> {
    required_env("AWS_REGION").or_else(|_| required_env("AWS_S3_REGION_NAME"))
}

fn resolve_bucket(primary_name: &str) -> Result<String, String> {
    required_env(primary_name).or_else(|_| required_env("AWS_STORAGE_BUCKET_NAME"))
}

fn required_env(name: &str) -> Result<String, String> {
    env::var(name)
        .map(|value| value.trim().to_string())
        .map_err(|_| format!("{name} is missing"))
        .and_then(|value| {
            if value.is_empty() {
                Err(format!("{name} is empty"))
            } else {
                Ok(value)
            }
        })
}

fn output_text(output: &Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined = format!("{stdout}{stderr}");
    let trimmed = combined.trim();

    if trimmed.is_empty() {
        "<no output>".to_string()
    } else {
        trimmed.lines().take(12).collect::<Vec<_>>().join("\n")
    }
}

fn now_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use super::parse_endpoint;

    #[test]
    fn parses_postgres_url_with_credentials() {
        assert_eq!(
            parse_endpoint("postgres://user:pass@db.example.com:5433/app", 5432).unwrap(),
            "db.example.com:5433"
        );
    }

    #[test]
    fn parses_redis_url_with_default_port() {
        assert_eq!(
            parse_endpoint("redis://cache.example.com/0", 6379).unwrap(),
            "cache.example.com:6379"
        );
    }

    #[test]
    fn parses_ipv6_url() {
        assert_eq!(
            parse_endpoint("redis://[2001:db8::1]:6380/0", 6379).unwrap(),
            "[2001:db8::1]:6380"
        );
    }
}
