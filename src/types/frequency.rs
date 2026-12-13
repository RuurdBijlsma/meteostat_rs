//! Defines the time frequency of Meteostat weather data.

use std::fmt;

/// Represents the time frequency or granularity of Meteostat weather data.
///
/// Used to specify the type of data to fetch (e.g., hourly temperature vs. daily average)
/// and influences the expected data schema and available date ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Frequency {
    /// Data recorded for each hour. Typically includes temperature, precipitation, wind, etc.
    Hourly,
    /// Aggregated or summarized data for each day. Often includes average/min/max temperature, daily precipitation sum, etc.
    Daily,
    /// Aggregated or summarized data for each month.
    Monthly,
}

impl Frequency {
    pub(crate) const fn path_segment(self) -> &'static str {
        match self {
            Self::Hourly => "hourly",
            Self::Daily => "daily",
            Self::Monthly => "monthly",
        }
    }
}

/// Allows formatting a `Frequency` variant using its `path_segment`.
///
/// # Examples
///
/// ```
/// use meteostat::Frequency;
///
/// assert_eq!(format!("{}", Frequency::Hourly), "hourly");
/// assert_eq!(Frequency::Daily.to_string(), "daily");
/// ```
impl fmt::Display for Frequency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.path_segment())
    }
}
