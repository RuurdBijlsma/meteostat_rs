//! Provides the `MonthlyClient` for initiating requests for Meteostat monthly weather data.
//!
//! This client acts as an intermediate builder, obtained via [`Meteostat::monthly()`],
//! allowing the user to specify the data source (station ID or location) before
//! executing the request to fetch monthly aggregated data.

use crate::meteostat::resolve_years;
use crate::{Frequency, LatLon, Meteostat, MeteostatError, MonthlyLazyFrame};
use bon::bon;

/// A client builder specifically for fetching monthly weather data.
///
/// Instances are created by calling [`Meteostat::monthly()`]. Methods on this struct
/// allow specifying the target (a specific station ID or a geographical location)
/// and optional parameters for location-based searches.
///
/// Calling `.station()` or `.location().call()` executes the request and returns a
/// [`Result<MonthlyLazyFrame, MeteostatError>`].
pub struct MonthlyClient<'a> {
    client: &'a Meteostat,
}

#[bon]
impl<'a> MonthlyClient<'a> {
    /// Creates a new `MonthlyClient`.
    ///
    /// This is typically called internally by [`Meteostat::monthly()`] and not directly by users.
    ///
    /// # Arguments
    ///
    /// * `client` - A reference to the configured `Meteostat` instance.
    pub(crate) const fn new(client: &'a Meteostat) -> Self {
        Self { client }
    }

    /// Initiates a builder to fetch monthly weather data for a specific weather station ID.
    ///
    /// Monthly data is one file for all years. `.year()` / `.year_range()` only
    /// filter the result in memory; they do not trigger extra requests.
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
    /// * `.year(i32)`: Keep one calendar year. Defaults to all available years.
    /// * `.year_range(i32, i32)`: Keep an inclusive year range; wins over `.year()`.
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
    /// # use meteostat::{Meteostat, MeteostatError, Month};
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), MeteostatError> {
    /// let client = Meteostat::new().await?;
    /// let station_id = "06240"; // Amsterdam Schiphol
    ///
    /// let monthly_lazy = client
    ///     .monthly()
    ///     .station(station_id)     // Required: Start builder with station ID
    ///     .year(2023)              // Optional: Defaults to all years
    ///     .call()                  // Required: Execute the fetch
    ///     .await?;                 // -> Result<MonthlyLazyFrame, MeteostatError>
    ///
    /// let july_2023_df = monthly_lazy.get_at(Month::new(7, 2023))?.frame.collect()?;
    /// println!("Monthly data for station {} in July 2023:\n{}", station_id, july_2023_df);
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
    ) -> Result<MonthlyLazyFrame, MeteostatError> {
        let years = resolve_years(year, year_range, false)?;
        let frame = self
            .client
            .data_from_station()
            .station(station)
            .maybe_years(years)
            .frequency(Frequency::Monthly)
            .call()
            .await?;
        Ok(MonthlyLazyFrame::new(frame))
    }

    /// Initiates a request to fetch monthly weather data for the nearest suitable
    /// station to a given location.
    ///
    /// You must provide the location. You can optionally specify:
    /// *   `.max_distance_km(f64)`: Maximum search radius (default: 50.0 km).
    /// *   `.station_limit(usize)`: Max number of candidate stations to *consider*
    ///     (default: 3).
    /// *   `.year(i32)`: Keep one calendar year (default: all years).
    /// *   `.year_range(i32, i32)`: Keep an inclusive year range; wins over `.year()`.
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
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), MeteostatError> {
    /// let client = Meteostat::new().await?;
    /// let berlin_center = LatLon(52.52, 13.40);
    ///
    /// let monthly_lazy = client
    ///     .monthly()
    ///     .location(berlin_center) // Required: Start builder with location
    ///     .year_range(2015, 2020)  // Optional: Keep an inclusive year range
    ///     .call()                  // Required: Execute the search & fetch
    ///     .await?;                 // -> Result<MonthlyLazyFrame, MeteostatError>
    ///
    /// let monthly_df = monthly_lazy.frame.collect()?;
    /// println!("Monthly data near {:?}:\n{}", berlin_center, monthly_df.head(Some(5)));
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
    ) -> Result<MonthlyLazyFrame, MeteostatError> {
        let years = resolve_years(year, year_range, false)?;
        let frame = self
            .client
            .data_from_location()
            .location(coordinate)
            .maybe_max_distance_km(max_distance_km)
            .maybe_station_limit(station_limit)
            .maybe_years(years)
            .frequency(Frequency::Monthly)
            .call()
            .await?;
        Ok(MonthlyLazyFrame::new(frame))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Year;

    // Helper to create a known location (Berlin Mitte)
    fn berlin_location() -> LatLon {
        LatLon(52.520_008, 13.404_954)
    }

    // MONTHLY
    #[tokio::test(flavor = "multi_thread")]
    async fn test_monthly_from_station() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let data = client
            .monthly()
            .station("06240") // Schiphol
            .call()
            .await?
            .frame
            .collect()?;
        assert!(data.height() > 0, "Expected some monthly data");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_monthly_from_station_with_filter() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let data = client
            .monthly()
            .station("10382")
            .year(2023)
            .call()
            .await?
            .get_for_period(Year(2023))?
            .frame
            .collect()?;
        assert!(
            data.height() > 0,
            "Expected > 0 rows of monthly data for 2023"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_monthly_from_location() -> Result<(), MeteostatError> {
        let client = Meteostat::new().await?;
        let data = client
            .monthly()
            .location(berlin_location())
            .call() // Call finishes the builder
            .await?
            .frame
            .collect()?;
        assert!(
            data.height() > 0,
            "Expected some monthly data for Berlin area"
        );
        Ok(())
    }
}
