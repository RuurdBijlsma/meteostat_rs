use crate::types::frequency::Frequency;
use crate::weather_data::data_loader::WeatherDataLoader;
use crate::weather_data::error::WeatherDataError;
use chrono::{DateTime, Datelike, Utc};
use polars::prelude::{col, concat, lit, LazyFrame, UnionArgs};
use std::collections::{hash_map::Entry, HashMap};
use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};
use tokio::sync::Mutex;

/// Inclusive year range requested by `.year()` / `.year_range()`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct YearSpan {
    pub start: i32,
    pub end: i32,
}

impl YearSpan {
    pub(crate) fn single(year: i32) -> Self {
        Self {
            start: year,
            end: year,
        }
    }

    fn is_single(self) -> bool {
        self.start == self.end
    }
}

type FrameCache = Mutex<HashMap<(String, Frequency, Option<i32>), LazyFrame>>;

pub struct FrameFetcher {
    loader: WeatherDataLoader,
    lazyframe_cache: FrameCache,
    cache_folder: PathBuf,
}

impl FrameFetcher {
    pub fn new(cache_dir: &Path) -> Self {
        Self {
            loader: WeatherDataLoader::new(cache_dir),
            lazyframe_cache: Mutex::new(HashMap::new()),
            cache_folder: cache_dir.to_path_buf(),
        }
    }

    pub async fn clear_cache_all(&self) -> Result<(), WeatherDataError> {
        let mut entries = tokio::fs::read_dir(&self.cache_folder)
            .await
            .map_err(|e| WeatherDataError::CacheDeletionError(self.cache_folder.clone(), e))?;

        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| WeatherDataError::CacheDeletionError(self.cache_folder.clone(), e))?
        {
            let file_path = entry.path();
            if file_path.is_file() {
                if let Some(extension) = file_path.extension() {
                    if extension == OsStr::new("parquet") {
                        match tokio::fs::remove_file(&file_path).await {
                            Ok(()) => {}
                            Err(e) if e.kind() == io::ErrorKind::NotFound => {} // Ignore if already gone
                            Err(e) => {
                                return Err(WeatherDataError::CacheDeletionError(
                                    file_path.clone(),
                                    e,
                                ))
                            }
                        }
                    }
                }
            }
        }

        self.lazyframe_cache.lock().await.clear();

        Ok(())
    }

    /// Removes every cached year for a station/frequency, plus in-memory keys.
    ///
    /// The trailing dash keeps `0624` from clearing `06240`; monthly is the
    /// single file `monthly-{station}.parquet`.
    pub async fn clear_cache(
        &self,
        station: &str,
        frequency: Frequency,
    ) -> Result<(), WeatherDataError> {
        let prefix = format!("{frequency}-{station}-");
        let monthly_file = format!("monthly-{station}.parquet");

        let mut entries = tokio::fs::read_dir(&self.cache_folder)
            .await
            .map_err(|e| WeatherDataError::CacheDeletionError(self.cache_folder.clone(), e))?;
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| WeatherDataError::CacheDeletionError(self.cache_folder.clone(), e))?
        {
            let file_path = entry.path();
            if !file_path.is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let matches = name.starts_with(&prefix)
                || (frequency == Frequency::Monthly && name == monthly_file);
            if matches {
                match tokio::fs::remove_file(&file_path).await {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => {
                        return Err(WeatherDataError::CacheDeletionError(file_path.clone(), e))
                    }
                }
            }
        }

        self.lazyframe_cache
            .lock()
            .await
            .retain(|(cached_station, cached_frequency, _), _| {
                !(cached_station == station && *cached_frequency == frequency)
            });

        Ok(())
    }

    /// Gets a `LazyFrame` for a station and frequency.
    ///
    /// Hourly/daily load one parquet file per year and concatenate them;
    /// monthly loads one file and applies the year filter lazily.
    pub async fn get_cache_lazyframe(
        &self,
        station: &str,
        frequency: Frequency,
        years: Option<YearSpan>,
    ) -> Result<LazyFrame, WeatherDataError> {
        match frequency {
            Frequency::Hourly | Frequency::Daily => {
                let span = years.unwrap_or_else(|| YearSpan::single(Utc::now().year()));
                self.load_years(station, frequency, span).await
            }
            Frequency::Monthly => {
                let frame = self.load_one(station, frequency, None).await?;
                Ok(match years {
                    Some(span) => frame.filter(
                        col("year")
                            .gt_eq(lit(span.start))
                            .and(col("year").lt_eq(lit(span.end))),
                    ),
                    None => frame,
                })
            }
        }
    }

    /// Loads a year range. A single year is strict; a range skips 404s and
    /// fails only if every year is missing.
    async fn load_years(
        &self,
        station: &str,
        frequency: Frequency,
        span: YearSpan,
    ) -> Result<LazyFrame, WeatherDataError> {
        let mut frames = Vec::new();
        for year in span.start..=span.end {
            match self.load_one(station, frequency, Some(year)).await {
                Ok(frame) => frames.push(frame),
                Err(error @ WeatherDataError::NoData { .. }) => {
                    if span.is_single() {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }

        match frames.len() {
            0 => Err(WeatherDataError::NoData {
                station: station.to_string(),
                frequency,
                year: None,
            }),
            1 => Ok(frames.pop().expect("length checked")),
            _ => {
                concat(frames, UnionArgs::default()).map_err(WeatherDataError::DataFrameProcessing)
            }
        }
    }

    /// Loads (and caches) one year. `None` is the monthly file.
    async fn load_one(
        &self,
        station: &str,
        frequency: Frequency,
        year: Option<i32>,
    ) -> Result<LazyFrame, WeatherDataError> {
        let key = (station.to_string(), frequency, year);
        self.refresh_if_stale(station, frequency, year).await?;

        {
            let cache = self.lazyframe_cache.lock().await;
            if let Some(frame) = cache.get(&key) {
                return Ok(frame.clone());
            }
        }

        let loaded = self.loader.get_frame(frequency, station, year).await?;

        let mut cache = self.lazyframe_cache.lock().await;
        match cache.entry(key) {
            Entry::Occupied(entry) => Ok(entry.get().clone()),
            Entry::Vacant(entry) => {
                entry.insert(loaded.clone());
                Ok(loaded)
            }
        }
    }

    async fn refresh_if_stale(
        &self,
        station: &str,
        frequency: Frequency,
        year: Option<i32>,
    ) -> Result<(), WeatherDataError> {
        let Some(modified) = self
            .loader
            .get_cache_modification_time(station, frequency, year)
            .await?
        else {
            return Ok(());
        };

        if !is_stale(modified.into(), frequency, year, SystemTime::now()) {
            return Ok(());
        }

        self.lazyframe_cache
            .lock()
            .await
            .remove(&(station.to_string(), frequency, year));

        let file = self
            .cache_folder
            .join(WeatherDataLoader::cache_file(frequency, station, year));
        match tokio::fs::remove_file(&file).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(WeatherDataError::CacheDeletionError(file, e)),
        }
    }
}

/// Freshness rule: current-year hourly/daily data expires after an hour, past
/// years never expire, monthly expires after a day.
fn is_stale(
    modified: SystemTime,
    frequency: Frequency,
    year: Option<i32>,
    now: SystemTime,
) -> bool {
    let age = now.duration_since(modified).unwrap_or(Duration::ZERO);
    match frequency {
        Frequency::Hourly | Frequency::Daily => {
            let current_year = DateTime::<Utc>::from(now).year();
            year.is_some_and(|year| year == current_year) && age > Duration::from_secs(60 * 60)
        }
        Frequency::Monthly => age > Duration::from_secs(24 * 60 * 60),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use polars::prelude::{df, DataFrame, ParquetWriter};
    use tempfile::tempdir;

    fn write_parquet(dir: &Path, name: &str, df: &mut DataFrame) {
        let mut file = std::fs::File::create(dir.join(name)).unwrap();
        ParquetWriter::new(&mut file).finish(df).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concatenates_multiple_years() {
        let dir = tempdir().unwrap();
        let fetcher = FrameFetcher::new(dir.path());
        write_parquet(
            dir.path(),
            "daily-1234-2020.parquet",
            &mut df!("year" => [2020i64, 2020]).unwrap(),
        );
        write_parquet(
            dir.path(),
            "daily-1234-2021.parquet",
            &mut df!("year" => [2021i64, 2021, 2021]).unwrap(),
        );

        let frame = fetcher
            .get_cache_lazyframe(
                "1234",
                Frequency::Daily,
                Some(YearSpan {
                    start: 2020,
                    end: 2021,
                }),
            )
            .await
            .unwrap();
        assert_eq!(frame.collect().unwrap().height(), 5);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn range_skips_missing_year() {
        let dir = tempdir().unwrap();
        let fetcher = FrameFetcher::new(dir.path());
        write_parquet(
            dir.path(),
            "daily-1234-2021.parquet",
            &mut df!("year" => [2021i64, 2021]).unwrap(),
        );

        // 2020 is a real 404 from the v2 API; the range must keep 2021.
        let frame = fetcher
            .get_cache_lazyframe(
                "1234",
                Frequency::Daily,
                Some(YearSpan {
                    start: 2020,
                    end: 2021,
                }),
            )
            .await
            .unwrap();
        assert_eq!(frame.collect().unwrap().height(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn range_with_every_year_missing_is_no_data() {
        let dir = tempdir().unwrap();
        let fetcher = FrameFetcher::new(dir.path());

        let error = fetcher
            .get_cache_lazyframe(
                "1234",
                Frequency::Daily,
                Some(YearSpan {
                    start: 1900,
                    end: 1901,
                }),
            )
            .await
            .err()
            .expect("expected an error");
        assert!(matches!(error, WeatherDataError::NoData { year: None, .. }));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn single_missing_year_is_strict() {
        let dir = tempdir().unwrap();
        let fetcher = FrameFetcher::new(dir.path());

        let error = fetcher
            .get_cache_lazyframe("1234", Frequency::Daily, Some(YearSpan::single(1900)))
            .await
            .err()
            .expect("expected an error");
        assert!(matches!(
            error,
            WeatherDataError::NoData {
                year: Some(1900),
                ..
            }
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn monthly_filters_requested_years() {
        let dir = tempdir().unwrap();
        let fetcher = FrameFetcher::new(dir.path());
        write_parquet(
            dir.path(),
            "monthly-1234.parquet",
            &mut df!("year" => [2020i64, 2021, 2022]).unwrap(),
        );

        let frame = fetcher
            .get_cache_lazyframe(
                "1234",
                Frequency::Monthly,
                Some(YearSpan {
                    start: 2021,
                    end: 2022,
                }),
            )
            .await
            .unwrap();
        let collected = frame.collect().unwrap();
        assert_eq!(collected.height(), 2);
        assert_eq!(
            collected.column("year").unwrap().i64().unwrap().get(0),
            Some(2021)
        );
    }

    #[test]
    fn staleness_boundaries() {
        let now = Utc.with_ymd_and_hms(2024, 6, 1, 0, 0, 0).unwrap();
        let now_system: SystemTime = now.into();
        let aged = |minutes: u64| now_system - Duration::from_secs(minutes * 60);

        assert!(!is_stale(
            aged(59),
            Frequency::Hourly,
            Some(2024),
            now_system
        ));
        assert!(is_stale(
            aged(61),
            Frequency::Hourly,
            Some(2024),
            now_system
        ));
        assert!(!is_stale(
            aged(60 * 24 * 365),
            Frequency::Daily,
            Some(2023),
            now_system
        ));
        assert!(!is_stale(
            aged(23 * 60),
            Frequency::Monthly,
            None,
            now_system
        ));
        assert!(is_stale(
            aged(25 * 60),
            Frequency::Monthly,
            None,
            now_system
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn clear_cache_removes_all_years_without_prefix_collision() {
        let dir = tempdir().unwrap();
        let fetcher = FrameFetcher::new(dir.path());
        for name in [
            "hourly-0624-2020.parquet",
            "hourly-0624-2021.parquet",
            "hourly-06240-2020.parquet",
            "monthly-0624.parquet",
            "monthly-06240.parquet",
        ] {
            tokio::fs::write(dir.path().join(name), b"x").await.unwrap();
        }

        fetcher
            .clear_cache("0624", Frequency::Hourly)
            .await
            .unwrap();
        assert!(!dir.path().join("hourly-0624-2020.parquet").exists());
        assert!(!dir.path().join("hourly-0624-2021.parquet").exists());
        assert!(dir.path().join("hourly-06240-2020.parquet").exists());

        fetcher
            .clear_cache("0624", Frequency::Monthly)
            .await
            .unwrap();
        assert!(!dir.path().join("monthly-0624.parquet").exists());
        assert!(dir.path().join("monthly-06240.parquet").exists());
    }
}
