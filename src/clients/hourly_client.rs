//! Provides the `HourlyClient` for initiating requests for Meteostat hourly weather data.
//!
//! This client acts as an intermediate builder, obtained via [`Meteostat::hourly()`],
//! allowing the user to specify the data source (station ID or location) before
//! executing the request to fetch hour-by-hour weather observations.

use crate::meteostat::resolve_years;
use crate::{Frequency, Hourly, HourlyLazyFrame, LatLon, Meteostat, MeteostatError};
use bon::bon;
use chrono::{DateTime, Datelike, Utc};

/// A client builder specifically for fetching hourly weather data.
///
/// Instances are created by calling [`Meteostat::hourly()`]. Methods on this struct
/// allow specifying the target (a specific station ID or a geographical location)
/// and optional parameters for location-based searches.
///
/// Calling `.station()` or `.location().call()` executes the request and returns a
/// [`Result<HourlyLazyFrame, MeteostatError>`].
pub struct HourlyClient<'a> {
    client: &'a Meteostat,
}

#[bon]
impl<'a> HourlyClient<'a> {
    /// Creates a new `HourlyClient`.
    ///
    /// This is typically called internally by [`Meteostat::hourly()`] and not directly by users.
    ///
    /// # Arguments
    ///
    /// * `client` - A reference to the configured `Meteostat` instance.
    pub(crate) const fn new(client: &'a Meteostat) -> Self {
        Self { client }
    }

    /// Initiates a builder to fetch hourly weather data for a specific weather station ID.
    ///
    /// This method sets the target station ID for the request.
    /// You can optionally select the data with `.year(y)` or `.year_range(start, end)`.
    /// Without either, the current UTC year is fetched.
    ///
    /// Finally, call `.call().await` on the resulting builder object to execute the
    /// data fetch.
    ///
    /// # Arguments (Initial Builder Method)
    ///
    /// * `station` - The unique identifier string of the weather station (e.g., "06240")
    ///   passed to the initial `.station()` call.
    ///
    /// # Optional Builder Methods
    ///
    /// * `.year(i32)`: Fetch one calendar year. Defaults to the current UTC year.
    /// * `.year_range(i32, i32)`: Fetch an inclusive year range; wins over `.year()`.
    ///
    /// # Errors
    ///
    /// Can return [`MeteostatError::WeatherData`] if fetching or parsing the underlying
    /// data file fails (e.g., network error, file not found, CSV parse error), and
    /// [`MeteostatError::InvalidYearRange`] if the range is reversed.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use meteostat::{Meteostat, MeteostatError};
    /// use chrono::{Utc, TimeZone};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), MeteostatError> {
    /// let client = Meteostat::new().await?;
    /// let station_id = "06240"; // Amsterdam Schiphol
    ///
    /// let hourly_lazy = client
    ///     .hourly()
    ///     .station(station_id)            // Required: Start builder with station ID
    ///     .year(2023)                     // Optional: Defaults to the current UTC year
    ///     .call()                         // Required: Execute the fetch
    ///     .await?;                        // -> Result<HourlyLazyFrame, MeteostatError>
    ///
    /// // Filter the result for a specific time range and collect
    /// let start_dt = Utc.with_ymd_and_hms(2023, 1, 1, 6, 0, 0).unwrap();
    /// let end_dt = Utc.with_ymd_and_hms(2023, 1, 1, 12, 0, 0).unwrap();
    /// let morning_df = hourly_lazy.get_range(start_dt, end_dt)?.frame.collect()?;
    ///
    /// println!("Hourly data for station {} on morning of 2023-01-01:\n{}", station_id, morning_df);
    /// # Ok(())
    /// # }
    /// ```
    #[builder(start_fn = station)]
    #[doc(hidden)]
    pub async fn build_station(
        &self,
        #[builder(start_fn)] station: &str,
        year: Option<i32>,
        #[builder(with = |start: i32, end: i32| (start, end))] year_range: Option<(i32, i32)>,
    ) -> Result<HourlyLazyFrame, MeteostatError> {
        let years = resolve_years(year, year_range, true)?;
        let frame = self
            .client
            .data_from_station()
            .station(station)
            .maybe_years(years)
            .frequency(Frequency::Hourly)
            .call()
            .await?;
        Ok(HourlyLazyFrame::new(frame))
    }

    /// Initiates a request to fetch hourly weather data for the nearest suitable
    /// station to a given location.
    ///
    /// You must provide the location. You can optionally specify:
    /// *   `.max_distance_km(f64)`: Maximum search radius (default: 50.0 km).
    /// *   `.station_limit(usize)`: Max number of candidate stations to *consider*
    ///     (default: 3).
    /// *   `.year(i32)`: Fetch one calendar year (default: current UTC year).
    /// *   `.year_range(i32, i32)`: Fetch an inclusive year range; wins over `.year()`.
    ///
    /// # Arguments (Initial Builder Method)
    ///
    /// * `coordinate` - The [`LatLon`] representing the geographical point of interest.
    ///
    /// # Errors
    ///
    /// Can return:
    /// *   [`MeteostatError::NoStationWithinRadius`]: If the initial station search finds no candidates.
    /// *   [`MeteostatError::NoDataFoundForNearbyStations`]: If candidate stations were found, but fetching failed for all.
    /// *   [`MeteostatError::LocateStation`]: If the underlying station search mechanism fails.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use meteostat::{Meteostat, MeteostatError, LatLon};
    /// use chrono::{Utc, TimeZone};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), MeteostatError> {
    /// let client = Meteostat::new().await?;
    /// let berlin_center = LatLon(52.52, 13.40);
    ///
    /// let hourly_lazy = client
    ///     .hourly()
    ///     .location(berlin_center) // Required: Start builder with location
    ///     .year(2023)              // Optional: Defaults to the current UTC year
    ///     .call()                  // Required: Execute the search & fetch
    ///     .await?;                 // -> Result<HourlyLazyFrame, MeteostatError>
    ///
    /// let start_dt = Utc.with_ymd_and_hms(2023, 8, 15, 0, 0, 0).unwrap();
    /// let end_dt = Utc.with_ymd_and_hms(2023, 8, 15, 23, 59, 59).unwrap();
    /// let day_df = hourly_lazy.get_range(start_dt, end_dt)?.frame.collect()?;
    ///
    /// println!("Hourly data near {:?} for 2023-08-15:\n{}", berlin_center, day_df.head(Some(6)));
    /// # Ok(())
    /// # }
    /// ```
    #[builder(start_fn = location)]
    #[doc(hidden)]
    pub async fn build_location(
        &self,
        #[builder(start_fn)] coordinate: LatLon,
        max_distance_km: Option<f64>,
        station_limit: Option<usize>,
        year: Option<i32>,
        #[builder(with = |start: i32, end: i32| (start, end))] year_range: Option<(i32, i32)>,
    ) -> Result<HourlyLazyFrame, MeteostatError> {
        let years = resolve_years(year, year_range, true)?;
        let frame = self
            .client
            .data_from_location()
            .location(coordinate)
            .maybe_max_distance_km(max_distance_km)
            .maybe_station_limit(station_limit)
            .maybe_years(years)
            .frequency(Frequency::Hourly)
            .call()
            .await?;

        Ok(HourlyLazyFrame::new(frame))
    }

    /// Initiates a request for the observation at the nearest station that has a
    /// row for the given datetime.
    ///
    /// Candidates are tried closest-first, up to `station_limit`, and the first
    /// one whose data contains a row for the rounded hour is returned. The year
    /// is taken from `datetime`. Rounding matches [`HourlyLazyFrame::get_at`]:
    /// minutes below 30 round down to the start of the hour, 30 and above round up.
    ///
    /// Stations whose year file cannot be fetched (for example a 404 or a
    /// transient network error) are skipped, so a failed lookup reports
    /// [`MeteostatError::NoDataFound`] rather than the underlying fetch error.
    ///
    /// # Arguments (Initial Builder Method)
    ///
    /// * `location` - The [`LatLon`] to search around.
    /// * `datetime` - The UTC instant to look up.
    ///
    /// # Optional Builder Methods
    ///
    /// * `.max_distance_km(f64)`: Maximum search radius (default: 50.0 km).
    /// * `.station_limit(usize)`: Max number of candidate stations to try
    ///   (default: 3).
    ///
    /// # Errors
    ///
    /// *   [`MeteostatError::NoStationWithinRadius`]: If no station matched the
    ///     search radius.
    /// *   [`MeteostatError::NoDataFound`]: If candidates were found, but none
    ///     had a row for the requested hour.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use chrono::{TimeZone, Utc};
    /// use meteostat::{LatLon, Meteostat, MeteostatError};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), MeteostatError> {
    /// let client = Meteostat::new().await?;
    /// let berlin_center = LatLon(52.52, 13.40);
    ///
    /// let hourly = client
    ///     .hourly()
    ///     .at(
    ///         berlin_center,
    ///         Utc.with_ymd_and_hms(2023, 7, 15, 12, 0, 0).unwrap(),
    ///     )
    ///     .max_distance_km(100.0)
    ///     .call()
    ///     .await?;
    ///
    /// println!("Temperature: {:?}", hourly.temperature);
    /// # Ok(())
    /// # }
    /// ```
    #[builder(start_fn = at)]
    #[doc(hidden)]
    pub async fn build_at(
        &self,
        #[builder(start_fn)] location: LatLon,
        #[builder(start_fn)] datetime: DateTime<Utc>,
        max_distance_km: Option<f64>,
        station_limit: Option<usize>,
    ) -> Result<Hourly, MeteostatError> {
        let max_distance_km = max_distance_km.unwrap_or(50.0);
        let station_limit = station_limit.unwrap_or(3);

        let candidates = self
            .client
            .find_stations()
            .location(location)
            .max_distance_km(max_distance_km)
            .station_limit(station_limit)
            .call();

        if candidates.is_empty() {
            return Err(MeteostatError::NoStationWithinRadius {
                radius: max_distance_km,
                lat: location.0,
                lon: location.1,
            });
        }

        let year = datetime.year();
        for candidate in candidates {
            let Ok(frame) = self
                .client
                .hourly()
                .station(&candidate.station.id)
                .year(year)
                .call()
                .await
            else {
                continue;
            };
            if let Ok(hourly) = frame
                .get_at(datetime)
                .and_then(|frame| frame.collect_single_hourly())
            {
                return Ok(hourly);
            }
        }

        Err(MeteostatError::NoDataFound {
            datetime: datetime.to_rfc3339(),
            latitude: location.0,
            longitude: location.1,
            granularity: Frequency::Hourly,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Month, Year};
    use chrono::TimeZone;

    // Helper to create a known location (Berlin Mitte)
    fn berlin_location() -> LatLon {
        LatLon(52.520_008, 13.404_954)
    }

    // HOURLY
    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_from_station_for_period() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let data = client
            .hourly()
            .station("06240") // Schiphol
            .year(2023)
            .call()
            .await?
            .frame
            .collect()?;
        assert!(data.height() > 0, "Expected some hourly data for 2023");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_from_station_with_filter() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let data = client
            .hourly()
            .station("06240") // Schiphol
            .year(2023)
            .call()
            .await?
            .get_for_period(Year(2023))?
            .frame
            .collect()?;
        assert!(
            data.height() > 5000,
            "Expected >5000 hours of data for 2023"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_from_station_at_specific_datetime() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let data = client
            .hourly()
            .station("06240") // Schiphol
            .year(2023)
            .call()
            .await?
            // Use a type that implements AnyDateTime, like chrono::DateTime<Utc>
            .get_at(chrono::DateTime::parse_from_rfc3339("2023-07-15T12:00:00Z").unwrap())?
            .frame
            .collect()?;
        // get_at should return 0 or 1 row for hourly data
        assert!(data.height() <= 1, "Expected 0 or 1 row for specific hour");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_from_location_for_period() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let data = client
            .hourly()
            .location(berlin_location())
            .year(2023)
            .call() // Call finishes the builder
            .await?
            .get_for_period(Month(2023, 7))? // Get July 2023
            .frame
            .collect()?;
        assert!(
            data.height() > 0,
            "Expected some hourly data for Berlin area in July 2023"
        );
        Ok(())
    }

    const CEFALU: LatLon = LatLon(38.029_080_555_555_6, 14.040_027_777_777_8);

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_at_falls_back_to_station_with_row() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let requested = Utc.with_ymd_and_hms(2025, 1, 10, 13, 15, 51).unwrap();

        // The closest station has a 2025 file but no row at 13:00 UTC.
        let nearest = client
            .hourly()
            .station("16442")
            .year(2025)
            .call()
            .await?
            .get_at(requested)?
            .collect_single_hourly();
        assert!(
            nearest.is_err(),
            "station 16442 now has a row at this hour; pick another fallback case"
        );

        let hourly = client
            .hourly()
            .at(CEFALU, requested)
            .max_distance_km(100.0)
            .call()
            .await?;

        assert_eq!(
            hourly.datetime,
            Utc.with_ymd_and_hms(2025, 1, 10, 13, 0, 0).unwrap()
        );
        assert_eq!(hourly.temperature, Some(12.5));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_at_derives_year_from_datetime() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let datetime = Utc.with_ymd_and_hms(2015, 7, 1, 12, 0, 0).unwrap();

        let hourly = client
            .hourly()
            .at(berlin_location(), datetime)
            .call()
            .await?;

        assert_eq!(hourly.datetime, datetime);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_at_rounds_to_nearest_hour() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;

        let down = client
            .hourly()
            .at(
                berlin_location(),
                Utc.with_ymd_and_hms(2023, 7, 15, 12, 29, 0).unwrap(),
            )
            .call()
            .await?;
        let up = client
            .hourly()
            .at(
                berlin_location(),
                Utc.with_ymd_and_hms(2023, 7, 15, 12, 30, 0).unwrap(),
            )
            .call()
            .await?;

        assert_eq!(
            down.datetime,
            Utc.with_ymd_and_hms(2023, 7, 15, 12, 0, 0).unwrap()
        );
        assert_eq!(
            up.datetime,
            Utc.with_ymd_and_hms(2023, 7, 15, 13, 0, 0).unwrap()
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_at_respects_max_distance() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let datetime = Utc.with_ymd_and_hms(2025, 1, 10, 13, 15, 0).unwrap();

        // 50 km only reaches the nearest station, which has no row for this hour.
        let err = client
            .hourly()
            .at(CEFALU, datetime)
            .max_distance_km(50.0)
            .call()
            .await
            .unwrap_err();
        assert!(
            matches!(err, MeteostatError::NoDataFound { .. }),
            "got {err:?}"
        );

        // 60 km reaches the next station, which has the row.
        let hourly = client
            .hourly()
            .at(CEFALU, datetime)
            .max_distance_km(60.0)
            .call()
            .await?;
        assert_eq!(hourly.temperature, Some(12.5));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_at_no_station_within_radius() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;

        let err = client
            .hourly()
            .at(
                CEFALU,
                Utc.with_ymd_and_hms(2025, 1, 10, 13, 15, 0).unwrap(),
            )
            .max_distance_km(1.0)
            .call()
            .await
            .unwrap_err();

        assert!(
            matches!(err, MeteostatError::NoStationWithinRadius { .. }),
            "got {err:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hourly_at_station_limit_limits_fallback() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;

        // The station with the row is in range but outside the candidate limit.
        let err = client
            .hourly()
            .at(
                CEFALU,
                Utc.with_ymd_and_hms(2025, 1, 10, 13, 15, 0).unwrap(),
            )
            .max_distance_km(100.0)
            .station_limit(1)
            .call()
            .await
            .unwrap_err();

        assert!(
            matches!(err, MeteostatError::NoDataFound { .. }),
            "got {err:?}"
        );
        Ok(())
    }
}
