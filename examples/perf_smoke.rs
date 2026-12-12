//! Pre/post-refactor performance smoke test.
//!
//! Emits one JSON object per line. Task 0 of the v2 refactor captures the
//! `pre-v2` numbers from the old bulk API with this harness.

use meteostat::{Frequency, InventoryRequest, LatLon, Meteostat, RequiredData};
use std::error::Error;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Instant;
use tempfile::tempdir;

const COLD_RUNS: usize = 5;
const WARM_RUNS: usize = 20;
const STATION: &str = "10637";
const LOCATION: LatLon = LatLon(50.038, 8.559);

fn dir_bytes(path: &Path) -> u64 {
    let mut total = 0;
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            total += dir_bytes(&path);
        } else if let Ok(meta) = entry.metadata() {
            total += meta.len();
        }
    }
    total
}

fn median(runs: &[f64]) -> f64 {
    let mut sorted = runs.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[sorted.len() / 2]
}

fn emit(op: &str, runs: Vec<f64>, cache_bytes: u64) {
    let min = runs.iter().copied().fold(f64::INFINITY, f64::min);
    let max = runs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let runs_json = runs
        .iter()
        .map(|v| format!("{v:.3}"))
        .collect::<Vec<_>>()
        .join(",");
    println!(
        "{{\"op\":\"{op}\",\"runs_ms\":[{runs_json}],\"median_ms\":{:.3},\"min_ms\":{min:.3},\"max_ms\":{max:.3},\"cache_bytes\":{cache_bytes}}}",
        median(&runs)
    );
}

async fn time_request(
    client: &Meteostat,
    frequency: Frequency,
    station: bool,
) -> Result<(), Box<dyn Error>> {
    match (frequency, station) {
        (Frequency::Hourly, true) => {
            let _ = client.hourly().station(STATION).call().await?;
        }
        (Frequency::Hourly, false) => {
            let _ = client.hourly().location(LOCATION).call().await?;
        }
        (Frequency::Daily, true) => {
            let _ = client.daily().station(STATION).call().await?;
        }
        (Frequency::Daily, false) => {
            let _ = client.daily().location(LOCATION).call().await?;
        }
        (Frequency::Monthly, true) => {
            let _ = client.monthly().station(STATION).call().await?;
        }
        (Frequency::Monthly, false) => {
            let _ = client.monthly().location(LOCATION).call().await?;
        }
        (Frequency::Climate, _) => unreachable!("climate is not part of the smoke set"),
    }
    Ok(())
}

async fn cold_new() -> Result<(), Box<dyn Error>> {
    let mut runs = Vec::with_capacity(COLD_RUNS);
    let mut bytes = 0;
    for _ in 0..COLD_RUNS {
        let dir = tempdir()?;
        let cache = dir.path().to_path_buf();
        let start = Instant::now();
        let _ = Meteostat::with_cache_folder(cache.clone()).await?;
        runs.push(start.elapsed().as_secs_f64() * 1000.0);
        bytes = dir_bytes(&cache);
    }
    emit("new.cold", runs, bytes);
    Ok(())
}

async fn warm_new() -> Result<(), Box<dyn Error>> {
    let dir = tempdir()?;
    let cache = dir.path().to_path_buf();
    let _ = Meteostat::with_cache_folder(cache.clone()).await?;

    let mut runs = Vec::with_capacity(WARM_RUNS);
    for _ in 0..WARM_RUNS {
        let start = Instant::now();
        let _ = Meteostat::with_cache_folder(cache.clone()).await?;
        runs.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    emit("new.warm", runs, dir_bytes(&cache));
    Ok(())
}

async fn cold_request(frequency: Frequency, station: bool) -> Result<(), Box<dyn Error>> {
    let name = format!(
        "{}.{}.cold",
        frequency,
        if station { "station" } else { "location" }
    );
    let mut runs = Vec::with_capacity(COLD_RUNS);
    let mut bytes = 0;
    for _ in 0..COLD_RUNS {
        let dir = tempdir()?;
        let cache = dir.path().to_path_buf();
        let client = Meteostat::with_cache_folder(cache.clone()).await?;
        let start = Instant::now();
        time_request(&client, frequency, station).await?;
        runs.push(start.elapsed().as_secs_f64() * 1000.0);
        bytes = dir_bytes(&cache);
    }
    emit(&name, runs, bytes);
    Ok(())
}

async fn warm_request(
    frequency: Frequency,
    station: bool,
    client: &Meteostat,
) -> Result<(), Box<dyn Error>> {
    let name = format!(
        "{}.{}.warm",
        frequency,
        if station { "station" } else { "location" }
    );
    // Warm the disk cache once; the timed calls should be in-memory hits.
    time_request(client, frequency, station).await?;

    let mut runs = Vec::with_capacity(WARM_RUNS);
    for _ in 0..WARM_RUNS {
        let start = Instant::now();
        time_request(client, frequency, station).await?;
        runs.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    emit(&name, runs, 0);
    Ok(())
}

async fn filter_collect(client: &Meteostat) -> Result<(), Box<dyn Error>> {
    use chrono::{NaiveDate, TimeZone, Utc};

    // Warm the cache for both frequencies before timing.
    let _ = client.hourly().station(STATION).call().await?;
    let _ = client.daily().station(STATION).call().await?;

    let hourly_day_start = Utc.with_ymd_and_hms(2023, 10, 26, 0, 0, 0).unwrap();
    let hourly_day_end = Utc.with_ymd_and_hms(2023, 10, 26, 23, 59, 59).unwrap();
    let daily_start = NaiveDate::from_ymd_opt(2023, 1, 1).unwrap();
    let daily_end = NaiveDate::from_ymd_opt(2023, 12, 31).unwrap();

    let mut hourly_runs = Vec::with_capacity(WARM_RUNS);
    let mut daily_runs = Vec::with_capacity(WARM_RUNS);
    for _ in 0..WARM_RUNS {
        let start = Instant::now();
        let hourly = client.hourly().station(STATION).call().await?;
        let _ = hourly
            .get_range(hourly_day_start, hourly_day_end)?
            .frame
            .collect()?;
        hourly_runs.push(start.elapsed().as_secs_f64() * 1000.0);

        let start = Instant::now();
        let daily = client.daily().station(STATION).call().await?;
        let _ = daily
            .get_range(daily_start, daily_end)?
            .frame
            .collect()?;
        daily_runs.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    emit("hourly.filter_collect", hourly_runs, 0);
    emit("daily.filter_collect", daily_runs, 0);
    Ok(())
}

async fn filter_collect_single(client: &Meteostat) -> Result<(), Box<dyn Error>> {
    use chrono::{TimeZone, Utc};

    let _ = client.hourly().station(STATION).call().await?;
    let moment = Utc.with_ymd_and_hms(2023, 10, 26, 0, 0, 0).unwrap();

    let mut runs = Vec::with_capacity(WARM_RUNS);
    for _ in 0..WARM_RUNS {
        let start = Instant::now();
        let _ = client
            .hourly()
            .station(STATION)
            .call()
            .await?
            .get_at(moment)?
            .collect_single_hourly()?;
        runs.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    emit("hourly.filter_collect_single", runs, 0);
    Ok(())
}

fn find_stations(client: &Meteostat) -> Result<(), Box<dyn Error>> {
    let _ = client
        .find_stations()
        .location(LOCATION)
        .station_limit(3)
        .inventory_request(InventoryRequest::new(
            Frequency::Hourly,
            RequiredData::FullYear(2020),
        ))
        .call();

    let mut runs = Vec::with_capacity(WARM_RUNS);
    for _ in 0..WARM_RUNS {
        let start = Instant::now();
        let _ = client
            .find_stations()
            .location(LOCATION)
            .station_limit(3)
            .inventory_request(InventoryRequest::new(
                Frequency::Hourly,
                RequiredData::FullYear(2020),
            ))
            .call();
        runs.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    emit("find_stations", runs, 0);
    Ok(())
}

fn emit_env() {
    let commit = Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let rustc = Command::new("rustc")
        .arg("--version")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let os = format!("{} {}", std::env::consts::OS, std::env::consts::ARCH);
    let cpu = std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_default();
    let date = chrono::Utc::now().to_rfc3339();
    println!(
        "{{\"op\":\"env\",\"commit\":\"{commit}\",\"rustc\":\"{rustc}\",\"os\":\"{os}\",\"cpu\":\"{cpu}\",\"date\":\"{date}\"}}"
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    emit_env();

    cold_new().await?;
    warm_new().await?;

    for frequency in [Frequency::Hourly, Frequency::Daily, Frequency::Monthly] {
        for station in [true, false] {
            cold_request(frequency, station).await?;
        }
    }

    let dir = tempdir()?;
    let warm_client = Meteostat::with_cache_folder(dir.path().to_path_buf()).await?;
    for frequency in [Frequency::Hourly, Frequency::Daily, Frequency::Monthly] {
        warm_request(frequency, true, &warm_client).await?;
        warm_request(frequency, false, &warm_client).await?;
    }
    filter_collect(&warm_client).await?;
    filter_collect_single(&warm_client).await?;
    find_stations(&warm_client)?;

    Ok(())
}
