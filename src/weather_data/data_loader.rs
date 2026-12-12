use crate::types::frequency::Frequency;
use crate::weather_data::error::WeatherDataError;
use async_compression::tokio::bufread::GzipDecoder;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use polars::frame::DataFrame;
use polars::prelude::*;
use reqwest::Client;
use std::collections::HashSet;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;
use tokio::io::AsyncReadExt;
use tokio::{fs, task};
use tokio_util::io::StreamReader;

#[derive(Debug, Clone)]
pub struct WeatherDataLoader {
    cache_dir: PathBuf,
    download_client: Client,
}

impl WeatherDataLoader {
    pub fn new(cache_dir: &Path) -> Self {
        let download_client = Client::new();
        Self {
            cache_dir: cache_dir.to_path_buf(),
            download_client,
        }
    }

    /// Returns the v2 download URL for one station/frequency/year.
    pub(crate) fn url(frequency: Frequency, station: &str, year: Option<i32>) -> String {
        match frequency {
            Frequency::Hourly | Frequency::Daily => format!(
                "https://data.meteostat.net/{}/{}/{}.csv.gz",
                frequency,
                year.expect("year required for hourly/daily"),
                station
            ),
            Frequency::Monthly => {
                format!("https://data.meteostat.net/monthly/{station}.csv.gz")
            }
            // Climate is removed in task 9; keep the match exhaustive until then.
            Frequency::Climate => unreachable!("climate normals are no longer supported"),
        }
    }

    /// Returns the parquet cache file name for one station/frequency/year.
    pub(crate) fn cache_file(frequency: Frequency, station: &str, year: Option<i32>) -> String {
        match frequency {
            Frequency::Hourly | Frequency::Daily => format!(
                "{}-{}-{}.parquet",
                frequency,
                station,
                year.expect("year required for hourly/daily")
            ),
            Frequency::Monthly => format!("monthly-{station}.parquet"),
            // Climate is removed in task 9; keep the match exhaustive until then.
            Frequency::Climate => unreachable!("climate normals are no longer supported"),
        }
    }

    /// Gets the last modification time of the cached Parquet file for a given
    /// station and frequency.
    ///
    /// This function is cross-platform.
    ///
    /// # Arguments
    ///
    /// * `station` - The ID of the station.
    /// * `frequency` - The data frequency.
    ///
    /// # Returns
    ///
    /// * `Ok(Some(NaiveDateTime))` - If the cache file exists and its modification
    ///   time could be determined (returned as UTC).
    /// * `Ok(None)` - If the cache file does not exist.
    /// * `Err(WeatherDataError)` - For I/O errors reading metadata.
    pub async fn get_cache_modification_time(
        &self,
        station: &str,
        frequency: Frequency,
        year: Option<i32>,
    ) -> Result<Option<DateTime<Utc>>, WeatherDataError> {
        let cache_filename = Self::cache_file(frequency, station, year);
        let parquet_path = self.cache_dir.join(&cache_filename);

        match fs::metadata(&parquet_path).await {
            Ok(metadata) => {
                // File exists, try to get modification time
                let modified_system_time = metadata
                    .modified()
                    .map_err(|e| WeatherDataError::CacheMetadataRead(parquet_path.clone(), e))?;

                // Convert SystemTime to chrono::DateTime<Utc>
                let modified_datetime_utc: DateTime<Utc> = DateTime::from(modified_system_time);

                Ok(Some(modified_datetime_utc))
            }
            Err(io_err) => {
                if io_err.kind() == std::io::ErrorKind::NotFound {
                    // File doesn't exist, this is a normal cache miss scenario
                    Ok(None)
                } else {
                    // Other error accessing metadata (permissions, etc.)
                    Err(WeatherDataError::CacheMetadataRead(parquet_path, io_err))
                }
            }
        }
    }

    /// Generic function to load a `DataFrame` for a given station and data type.
    /// Handles caching and downloading. Returns a `LazyFrame` with schema-specific column names and types.
    pub async fn get_frame(
        &self,
        data_type: Frequency,
        station: &str,
        year: Option<i32>,
    ) -> Result<LazyFrame, WeatherDataError> {
        let cache_filename = Self::cache_file(data_type, station, year);
        let parquet_path = self.cache_dir.join(&cache_filename);

        if fs::metadata(&parquet_path).await.is_err() {
            let station_id = station.to_string();

            let raw_bytes = self.download(data_type, &station_id, year).await?;
            let df = Self::csv_to_dataframe(raw_bytes, &station_id, data_type, year).await?;

            fs::create_dir_all(&self.cache_dir)
                .await
                .map_err(|e| WeatherDataError::CacheDirCreation(self.cache_dir.clone(), e))?;

            // Pass df by value (ownership moves to cache_dataframe)
            Self::cache_dataframe(df, &parquet_path).await?;
        }

        let pl_path = PlRefPath::try_from_path(&parquet_path)
            .map_err(|e| WeatherDataError::ParquetScan(parquet_path.clone(), e))?;

        LazyFrame::scan_parquet(pl_path, ScanArgsParquet::default())
            .map_err(|e| WeatherDataError::ParquetScan(parquet_path, e))
    }

    /// Downloads and decompresses data for a specific type and station.
    async fn download(
        &self,
        data_type: Frequency,
        station: &str,
        year: Option<i32>,
    ) -> Result<Vec<u8>, WeatherDataError> {
        let url = Self::url(data_type, station, year);

        let response = self
            .download_client
            .get(&url)
            .send()
            .await
            .map_err(|e| WeatherDataError::NetworkRequest(url.clone(), e))?;

        let response = match response.error_for_status() {
            Ok(resp) => resp,
            Err(e) => {
                return if let Some(status) = e.status() {
                    if status == reqwest::StatusCode::NOT_FOUND {
                        Err(WeatherDataError::NoData {
                            station: station.to_string(),
                            frequency: data_type,
                            year,
                        })
                    } else {
                        Err(WeatherDataError::HttpStatus {
                            url,
                            status,
                            source: e,
                        })
                    }
                } else {
                    Err(WeatherDataError::NetworkRequest(url, e))
                };
            }
        };

        let stream = response.bytes_stream().map_err(std::io::Error::other);
        let stream_reader = StreamReader::new(stream);
        let mut decoder = GzipDecoder::new(stream_reader);
        let mut decompressed = Vec::new();
        // Map IO error during decompression
        decoder
            .read_to_end(&mut decompressed)
            .await
            .map_err(WeatherDataError::DownloadIo)?;
        Ok(decompressed)
    }

    /// Canonicalises a v2 CSV (with header) into the schema the frame wrappers read.
    async fn csv_to_dataframe(
        bytes: Vec<u8>,
        station: &str,
        data_type: Frequency,
        year: Option<i32>,
    ) -> Result<DataFrame, WeatherDataError> {
        let station_owned = station.to_string();

        task::spawn_blocking(move || {
            Self::canonicalise_csv(&bytes, data_type).map_err(|source| {
                WeatherDataError::CsvParse {
                    station: station_owned,
                    frequency: data_type,
                    year,
                    source,
                }
            })
        })
        .await?
    }

    /// Projects a header-bearing v2 CSV onto the canonical columns.
    ///
    /// Headers vary per station: missing columns become nulls, renames are
    /// applied (`snwd`->`snow`, daily/monthly `temp`->`tavg`) and every
    /// `*_source` column is dropped.
    fn canonicalise_csv(bytes: &[u8], frequency: Frequency) -> Result<DataFrame, PolarsError> {
        let df = CsvReadOptions::default()
            .with_has_header(true)
            .into_reader_with_file_handle(Cursor::new(bytes.to_vec()))
            .finish()?;

        let columns: HashSet<&str> = df
            .get_column_names()
            .into_iter()
            .map(|name| name.as_str())
            .collect();
        let field = |source: &str, target: &str, dtype: DataType| {
            if columns.contains(source) {
                col(source).cast(dtype).alias(target)
            } else {
                lit(NULL).cast(dtype).alias(target)
            }
        };

        let mut exprs = Vec::new();
        match frequency {
            Frequency::Hourly => {
                exprs.push(
                    datetime(
                        DatetimeArgs::new(col("year"), col("month"), col("day"))
                            .with_hour(col("hour"))
                            .with_time_unit(TimeUnit::Milliseconds),
                    )
                    .alias("datetime"),
                );
                exprs.extend([
                    field("temp", "temp", DataType::Float64),
                    field("rhum", "rhum", DataType::Int64),
                    field("prcp", "prcp", DataType::Float64),
                    field("snwd", "snow", DataType::Int64),
                    field("wdir", "wdir", DataType::Int64),
                    field("wspd", "wspd", DataType::Float64),
                    field("wpgt", "wpgt", DataType::Float64),
                    field("pres", "pres", DataType::Float64),
                    field("tsun", "tsun", DataType::Int64),
                    field("cldc", "cldc", DataType::Int64),
                    field("coco", "coco", DataType::Int64),
                ]);
            }
            Frequency::Daily => {
                exprs.push(
                    datetime(
                        DatetimeArgs::new(col("year"), col("month"), col("day"))
                            .with_time_unit(TimeUnit::Milliseconds),
                    )
                    .cast(DataType::Date)
                    .alias("date"),
                );
                exprs.extend([
                    field("temp", "tavg", DataType::Float64),
                    field("tmin", "tmin", DataType::Float64),
                    field("tmax", "tmax", DataType::Float64),
                    field("rhum", "rhum", DataType::Int64),
                    field("prcp", "prcp", DataType::Float64),
                    field("snwd", "snow", DataType::Int64),
                    field("wspd", "wspd", DataType::Float64),
                    field("wpgt", "wpgt", DataType::Float64),
                    field("pres", "pres", DataType::Float64),
                    field("tsun", "tsun", DataType::Int64),
                    field("cldc", "cldc", DataType::Int64),
                ]);
            }
            Frequency::Monthly => {
                exprs.extend([
                    field("year", "year", DataType::Int64),
                    field("month", "month", DataType::Int64),
                    field("temp", "tavg", DataType::Float64),
                    field("tmin", "tmin", DataType::Float64),
                    field("tmax", "tmax", DataType::Float64),
                    field("txmn", "txmn", DataType::Float64),
                    field("txmx", "txmx", DataType::Float64),
                    field("prcp", "prcp", DataType::Float64),
                    field("pres", "pres", DataType::Float64),
                    field("tsun", "tsun", DataType::Int64),
                ]);
            }
            // Climate is removed in task 9; keep the match exhaustive until then.
            Frequency::Climate => unreachable!("climate normals are no longer supported"),
        }

        df.lazy().select(exprs).collect()
    }

    /// Writes a `DataFrame` to a Parquet file atomically using a temporary file.
    async fn cache_dataframe(mut df: DataFrame, path: &Path) -> Result<(), WeatherDataError> {
        let path_buf = path.to_path_buf();
        task::spawn_blocking(move || {
            let parent = path_buf.parent().ok_or_else(|| {
                WeatherDataError::ParquetWriteIo(
                    path_buf.clone(),
                    std::io::Error::new(std::io::ErrorKind::NotFound, "No parent directory"),
                )
            })?;
            if path_buf.exists() {
                return Ok::<(), WeatherDataError>(());
            }
            let mut temp_file = NamedTempFile::new_in(parent)
                .map_err(|e| WeatherDataError::ParquetWriteIo(path_buf.clone(), e))?;
            ParquetWriter::new(&mut temp_file)
                .with_compression(ParquetCompression::Snappy)
                .finish(&mut df)
                .map_err(|e| WeatherDataError::ParquetWritePolars(path_buf.clone(), e))?;
            if path_buf.exists() {
                return Ok::<(), WeatherDataError>(());
            }
            if let Err(err) = temp_file.persist(&path_buf) {
                if path_buf.exists() {
                    return Ok::<(), WeatherDataError>(());
                }
                return Err(WeatherDataError::ParquetWriteIo(
                    path_buf.clone(),
                    err.error,
                ));
            }
            Ok::<(), WeatherDataError>(())
        })
        .await??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_targets_per_year_endpoints() {
        assert_eq!(
            WeatherDataLoader::url(Frequency::Hourly, "10637", Some(2023)),
            "https://data.meteostat.net/hourly/2023/10637.csv.gz"
        );
        assert_eq!(
            WeatherDataLoader::url(Frequency::Daily, "10637", Some(2023)),
            "https://data.meteostat.net/daily/2023/10637.csv.gz"
        );
        assert_eq!(
            WeatherDataLoader::url(Frequency::Monthly, "10637", None),
            "https://data.meteostat.net/monthly/10637.csv.gz"
        );
    }

    #[test]
    fn cache_file_includes_year_for_hourly_and_daily() {
        assert_eq!(
            WeatherDataLoader::cache_file(Frequency::Hourly, "10637", Some(2023)),
            "hourly-10637-2023.parquet"
        );
        assert_eq!(
            WeatherDataLoader::cache_file(Frequency::Daily, "10637", Some(2023)),
            "daily-10637-2023.parquet"
        );
        assert_eq!(
            WeatherDataLoader::cache_file(Frequency::Monthly, "10637", None),
            "monthly-10637.parquet"
        );
    }

    use chrono::{NaiveDate, TimeZone, Utc};

    fn names(df: &DataFrame) -> Vec<String> {
        df.get_column_names()
            .iter()
            .map(|name| name.to_string())
            .collect()
    }

    fn f64_at(df: &DataFrame, name: &str) -> Option<f64> {
        df.column(name).unwrap().f64().unwrap().get(0)
    }

    fn i64_at(df: &DataFrame, name: &str) -> Option<i64> {
        df.column(name).unwrap().i64().unwrap().get(0)
    }

    #[test]
    fn hourly_csv_uses_canonical_columns() {
        let csv = b"year,month,day,hour,temp,temp_source,rhum,prcp,snwd,wdir,wspd,wpgt,pres,tsun,cldc,coco\n\
2023,10,26,0,12.5,nasa,81,0.0,0,220,10.1,17.0,1017.4,0,7,4\n";
        let df = WeatherDataLoader::canonicalise_csv(csv, Frequency::Hourly).unwrap();

        assert_eq!(
            names(&df),
            vec![
                "datetime", "temp", "rhum", "prcp", "snow", "wdir", "wspd", "wpgt", "pres", "tsun",
                "cldc", "coco"
            ]
        );

        let millis = Utc
            .with_ymd_and_hms(2023, 10, 26, 0, 0, 0)
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            df.column("datetime").unwrap().datetime().unwrap().phys.get(0),
            Some(millis)
        );
        assert_eq!(f64_at(&df, "temp"), Some(12.5));
        assert_eq!(i64_at(&df, "rhum"), Some(81));
        assert_eq!(i64_at(&df, "snow"), Some(0));
        assert_eq!(i64_at(&df, "wdir"), Some(220));
        assert_eq!(i64_at(&df, "tsun"), Some(0));
        assert_eq!(i64_at(&df, "cldc"), Some(7));
        assert_eq!(i64_at(&df, "coco"), Some(4));
    }

    #[test]
    fn hourly_missing_optional_columns_become_nulls() {
        let csv = b"year,month,day,hour,temp,rhum\n2023,10,26,1,11.0,80\n";
        let df = WeatherDataLoader::canonicalise_csv(csv, Frequency::Hourly).unwrap();

        assert_eq!(f64_at(&df, "temp"), Some(11.0));
        assert_eq!(i64_at(&df, "snow"), None);
        assert_eq!(i64_at(&df, "wdir"), None);
        assert_eq!(f64_at(&df, "wpgt"), None);
        assert_eq!(i64_at(&df, "tsun"), None);
    }

    #[test]
    fn daily_csv_renames_temp_and_parses_date() {
        let csv = b"year,month,day,temp,tmin,tmax,rhum,prcp,wspd,wpgt,pres,cldc\n\
2023,1,1,12.0,8.1,15.1,76,0.0,11.5,37.1,1019.6,7\n";
        let df = WeatherDataLoader::canonicalise_csv(csv, Frequency::Daily).unwrap();

        let columns = names(&df);
        assert_eq!(
            columns,
            vec![
                "date", "tavg", "tmin", "tmax", "rhum", "prcp", "snow", "wspd", "wpgt", "pres",
                "tsun", "cldc"
            ]
        );
        assert!(!columns.iter().any(|name| name == "wdir"));

        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        let days = (NaiveDate::from_ymd_opt(2023, 1, 1).unwrap() - epoch).num_days() as i32;
        assert_eq!(
            df.column("date").unwrap().date().unwrap().phys.get(0),
            Some(days)
        );
        assert_eq!(f64_at(&df, "tavg"), Some(12.0));
        assert_eq!(i64_at(&df, "rhum"), Some(76));
        assert_eq!(i64_at(&df, "cldc"), Some(7));
        assert_eq!(i64_at(&df, "snow"), None);
        assert_eq!(i64_at(&df, "tsun"), None);
    }

    #[test]
    fn monthly_csv_keeps_absolute_extremes() {
        let csv = b"year,month,temp,tmin,tmax,txmn,txmx,prcp,pres\n\
2023,7,20.4,14.1,26.1,8.9,35.2,80.0,1013.0\n";
        let df = WeatherDataLoader::canonicalise_csv(csv, Frequency::Monthly).unwrap();

        let columns = names(&df);
        assert_eq!(
            columns,
            vec![
                "year", "month", "tavg", "tmin", "tmax", "txmn", "txmx", "prcp", "pres", "tsun"
            ]
        );
        assert!(!columns.iter().any(|name| name == "wspd"));

        assert_eq!(i64_at(&df, "year"), Some(2023));
        assert_eq!(i64_at(&df, "month"), Some(7));
        assert_eq!(f64_at(&df, "tavg"), Some(20.4));
        assert_eq!(f64_at(&df, "txmn"), Some(8.9));
        assert_eq!(f64_at(&df, "txmx"), Some(35.2));
        assert_eq!(i64_at(&df, "tsun"), None);
    }
}
