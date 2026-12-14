use crate::stations::error::LocateStationError;
use crate::types::station::Station;
use haversine::{Location as HaversineLocation, Units, distance};
use polars::prelude::*;
use reqwest::Client;
use rstar::RTree;
use std::cmp::Ordering;
use std::fs::remove_file;
use std::io::{self, Write};
use std::path::Path;
use std::time::{Duration, SystemTime};
use tokio::task;

const DATA_URL: &str = "https://data.meteostat.net/stations.parquet";
pub const RKYV_CACHE_FILE_NAME: &str = "stations.rkyv";
const CACHE_MAX_AGE: Duration = Duration::from_hours(24);

#[derive(Debug, Clone)]
pub struct StationLocator {
    rtree: RTree<Station>,
}

impl StationLocator {
    pub async fn new(cache_dir: &Path) -> Result<Self, LocateStationError> {
        let cache_file = cache_dir.join(RKYV_CACHE_FILE_NAME);

        let stations = if is_fresh(&cache_file) {
            let path = cache_file.clone();
            if let Ok(stations) =
                task::spawn_blocking(move || Self::get_cached_stations(&path)).await?
            {
                stations
            } else {
                let _ = remove_file(&cache_file);
                Self::fetch_and_cache(&cache_file).await?
            }
        } else {
            Self::fetch_and_cache(&cache_file).await?
        };

        let rtree = RTree::bulk_load(stations);
        Ok(Self { rtree })
    }

    async fn fetch_and_cache(cache_file: &Path) -> Result<Vec<Station>, LocateStationError> {
        let stations = Self::fetch_stations().await?;
        Self::cache_stations(&stations, cache_file).await?;
        Ok(stations)
    }

    fn get_cached_stations(cache_path: &Path) -> Result<Vec<Station>, LocateStationError> {
        let bytes = std::fs::read(cache_path)
            .map_err(|e| LocateStationError::CacheRead(cache_path.to_path_buf(), e))?;
        rkyv::from_bytes::<Vec<Station>, rkyv::rancor::Error>(&bytes)
            .map_err(|e| LocateStationError::CacheDecode(cache_path.to_path_buf(), e))
    }

    async fn fetch_stations() -> Result<Vec<Station>, LocateStationError> {
        let client = Client::new();
        let response = client
            .get(DATA_URL)
            .send()
            .await
            .map_err(|e| LocateStationError::NetworkRequest(DATA_URL.to_string(), e))?;
        let response = match response.error_for_status() {
            Ok(resp) => resp,
            Err(e) => {
                return if let Some(status) = e.status() {
                    Err(LocateStationError::HttpStatus {
                        url: DATA_URL.to_string(),
                        status,
                        source: e,
                    })
                } else {
                    Err(LocateStationError::NetworkRequest(DATA_URL.to_string(), e))
                };
            }
        };
        let bytes = response
            .bytes()
            .await
            .map_err(|e| LocateStationError::NetworkRequest(DATA_URL.to_string(), e))?;

        let stations = task::spawn_blocking(move || {
            let mut temp =
                tempfile::NamedTempFile::new().map_err(LocateStationError::DownloadIo)?;
            temp.write_all(&bytes)
                .map_err(LocateStationError::DownloadIo)?;
            temp.flush().map_err(LocateStationError::DownloadIo)?;

            let pl_path = PlRefPath::try_from_path(temp.path())?;
            let df = LazyFrame::scan_parquet(pl_path, ScanArgsParquet::default())?
                .select(station_columns())
                .collect()?;
            stations_from_dataframe(&df)
        })
        .await??;

        Ok(stations)
    }

    async fn cache_stations(
        stations: &[Station],
        cache_path: &Path,
    ) -> Result<(), LocateStationError> {
        let stations = stations.to_vec();
        let rkyv_data = task::spawn_blocking(move || {
            rkyv::to_bytes::<rkyv::rancor::Error>(&stations)
                .map_err(LocateStationError::CacheEncode)
        })
        .await??;

        let path_buf = cache_path.to_path_buf();
        task::spawn_blocking(move || {
            let parent = path_buf.parent().ok_or_else(|| {
                LocateStationError::CacheWrite(
                    path_buf.clone(),
                    io::Error::new(io::ErrorKind::NotFound, "No parent directory"),
                )
            })?;
            let mut temp_file = tempfile::NamedTempFile::new_in(parent)
                .map_err(|e| LocateStationError::CacheWrite(path_buf.clone(), e))?;
            temp_file
                .write_all(&rkyv_data)
                .map_err(|e| LocateStationError::CacheWrite(path_buf.clone(), e))?;
            temp_file
                .flush()
                .map_err(|e| LocateStationError::CacheWrite(path_buf.clone(), e))?;
            match temp_file.persist(&path_buf) {
                Ok(_) => {}
                // Another writer won the race (or the file appeared); the cache
                // is valid either way.
                Err(_) if path_buf.exists() => {}
                Err(e) => {
                    return Err(LocateStationError::CacheWrite(path_buf.clone(), e.error));
                }
            }
            Ok::<(), LocateStationError>(())
        })
        .await??;

        Ok(())
    }

    /// Clears the cache and rebuilds the rtree from fresh data.
    pub async fn rebuild_cache(&mut self, cache_dir: &Path) -> Result<(), LocateStationError> {
        let cache_file = cache_dir.join(RKYV_CACHE_FILE_NAME);
        if cache_file.exists() {
            remove_file(&cache_file)
                .map_err(|e| LocateStationError::CacheWrite(cache_file.clone(), e))?;
        }
        let stations = Self::fetch_stations().await?;
        Self::cache_stations(&stations, &cache_file).await?;
        self.rtree = RTree::bulk_load(stations);
        Ok(())
    }

    /// Finds up to `n_results` nearest stations within `max_distance_km`.
    pub fn query(
        &self,
        latitude: f64,
        longitude: f64,
        n_results: usize,
        max_distance_km: f64,
    ) -> Vec<(Station, f64)> {
        if n_results == 0 {
            return vec![];
        }

        let query_point = [latitude, longitude];
        // Heuristic: check a few more candidates than needed to absorb the
        // difference between R-tree and Haversine distance and the radius cut.
        let candidate_limit = (n_results * 2).max(20);

        let mut stations_with_dist: Vec<(Station, f64)> = self
            .rtree
            .nearest_neighbor_iter(query_point)
            .take(candidate_limit)
            .filter_map(|station| {
                let dist_km = distance(
                    HaversineLocation {
                        latitude,
                        longitude,
                    },
                    HaversineLocation {
                        latitude: station.latitude,
                        longitude: station.longitude,
                    },
                    Units::Kilometers,
                );
                (dist_km <= max_distance_km).then(|| (station.clone(), dist_km))
            })
            .collect();

        stations_with_dist.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(Ordering::Equal));
        stations_with_dist.truncate(n_results);
        stations_with_dist
    }
}

fn is_fresh(path: &Path) -> bool {
    std::fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|age| age < CACHE_MAX_AGE)
}

fn station_columns() -> Vec<Expr> {
    vec![
        col("id").cast(DataType::String),
        col("name").cast(DataType::String),
        col("country").cast(DataType::String),
        col("region").cast(DataType::String),
        col("latitude").cast(DataType::Float64),
        col("longitude").cast(DataType::Float64),
        col("elevation").cast(DataType::Int32),
        col("timezone").cast(DataType::String),
    ]
}

fn stations_from_dataframe(df: &DataFrame) -> Result<Vec<Station>, LocateStationError> {
    let id = df.column("id")?.str()?;
    let name = df.column("name")?.str()?;
    let country = df.column("country")?.str()?;
    let region = df.column("region")?.str()?;
    let latitude = df.column("latitude")?.f64()?;
    let longitude = df.column("longitude")?.f64()?;
    let elevation = df.column("elevation")?.i32()?;
    let timezone = df.column("timezone")?.str()?;

    let mut stations = Vec::with_capacity(df.height());
    for i in 0..df.height() {
        let (Some(id), Some(name), Some(latitude), Some(longitude)) =
            (id.get(i), name.get(i), latitude.get(i), longitude.get(i))
        else {
            continue;
        };
        stations.push(Station {
            id: id.to_string(),
            name: name.to_string(),
            country: country.get(i).map(str::to_string),
            region: region.get(i).map(str::to_string),
            latitude,
            longitude,
            elevation: elevation.get(i),
            timezone: timezone.get(i).map(str::to_string),
        });
    }
    Ok(stations)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::get_cache_dir;

    async fn get_locator() -> Result<StationLocator, LocateStationError> {
        let cache_path = get_cache_dir().expect("Failed to get cache dir for tests");
        tokio::fs::create_dir_all(&cache_path)
            .await
            .expect("Failed to create cache dir");
        StationLocator::new(&cache_path).await
    }

    fn validate_results(results: &[(Station, f64)], expected_max_len: usize, max_distance_km: f64) {
        assert!(
            results.len() <= expected_max_len,
            "Expected max {} results, got {}",
            expected_max_len,
            results.len()
        );
        let mut last_dist = -1.0;
        for (i, (station, dist)) in results.iter().enumerate() {
            assert!(
                *dist <= max_distance_km + 1e-9,
                "Result {} ({}) distance {} > max {}",
                i,
                station.id,
                dist,
                max_distance_km
            );
            assert!(
                *dist >= last_dist - 1e-9,
                "Result {} ({}) distance {} < previous {}",
                i,
                station.id,
                dist,
                last_dist
            );
            last_dist = *dist;
        }
    }

    #[test]
    fn dataframe_converts_to_stations() {
        let df = df!(
            "id" => ["10637"],
            "name" => ["Frankfurt"],
            "country" => [Some("DE")],
            "region" => [None::<&str>],
            "latitude" => [50.038],
            "longitude" => [8.559],
            "elevation" => [Some(111i32)],
            "timezone" => [Some("Europe/Berlin")],
        )
        .unwrap();

        let stations = stations_from_dataframe(&df).unwrap();
        assert_eq!(stations.len(), 1);
        let station = &stations[0];
        assert_eq!(station.id, "10637");
        assert_eq!(station.name, "Frankfurt");
        assert_eq!(station.country.as_deref(), Some("DE"));
        assert_eq!(station.region, None);
        assert_eq!(station.latitude, 50.038);
        assert_eq!(station.longitude, 8.559);
        assert_eq!(station.elevation, Some(111));
        assert_eq!(station.timezone.as_deref(), Some("Europe/Berlin"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_basic_query_no_filters() -> Result<(), LocateStationError> {
        let locator = get_locator().await?;
        let results = locator.query(40.7128, -74.0060, 5, 100.0);
        validate_results(&results, 5, 100.0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_query_berlin() -> Result<(), LocateStationError> {
        let locator = get_locator().await?;
        let results = locator.query(52.5200, 13.4050, 3, 150.0);
        validate_results(&results, 3, 150.0);
        assert_ne!(results.as_slice(), &[]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_query_no_results_tight_radius() -> Result<(), LocateStationError> {
        let locator = get_locator().await?;
        let results = locator.query(0.0, 0.0, 5, 1.0);
        validate_results(&results, 5, 1.0);
        assert_eq!(results.as_slice(), &[]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_query_n_results_zero() -> Result<(), LocateStationError> {
        let locator = get_locator().await?;
        let results = locator.query(40.7128, -74.0060, 0, 500.0);
        assert_eq!(results.as_slice(), &[]);
        Ok(())
    }
}
