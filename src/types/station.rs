//! Defines the Meteostat weather station metadata and its spatial index impls.

use crate::LatLon;
use rkyv::{Archive, Deserialize as ArchiveDeserialize, Serialize as ArchiveSerialize};
use rstar::{AABB, PointDistance, RTreeObject};
use serde::{Deserialize, Serialize};

/// Links a station with a distance to a point.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct StationWithDistance {
    pub station: Station,
    pub distance_km: f64,
    pub requested_point: LatLon,
}

/// A weather station from `stations.parquet`.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
#[derive(Archive, ArchiveSerialize, ArchiveDeserialize)]
pub struct Station {
    /// The unique Meteostat station identifier (e.g., "10637").
    pub id: String,
    /// The station name.
    pub name: String,
    /// The country code where the station is located (e.g., "NL", "DE").
    pub country: Option<String>,
    /// The region code (state, province, etc.), if available.
    pub region: Option<String>,
    /// Latitude in decimal degrees (positive for North, negative for South).
    pub latitude: f64,
    /// Longitude in decimal degrees (positive for East, negative for West).
    pub longitude: f64,
    /// Elevation above sea level in meters, if available.
    pub elevation: Option<i32>,
    /// The IANA timezone name for the station's location (e.g., "Europe/Amsterdam").
    pub timezone: Option<String>,
}

impl RTreeObject for Station {
    type Envelope = AABB<[f64; 2]>;

    fn envelope(&self) -> Self::Envelope {
        AABB::from_point([self.latitude, self.longitude])
    }
}

impl PointDistance for Station {
    fn distance_2(&self, point: &[f64; 2]) -> f64 {
        let dx = self.latitude - point[0];
        let dy = self.longitude - point[1];
        dx.mul_add(dx, dy * dy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstar::RTree;

    fn station(id: &str, latitude: f64, longitude: f64) -> Station {
        Station {
            id: id.to_string(),
            name: "Test".to_string(),
            country: Some("DE".to_string()),
            region: None,
            latitude,
            longitude,
            elevation: Some(34),
            timezone: Some("Europe/Berlin".to_string()),
        }
    }

    #[test]
    fn rtree_queries_flattened_coordinates() {
        let berlin = station("10384", 52.52, 13.40);
        let tree = RTree::bulk_load(vec![berlin.clone()]);

        let nearest = tree.nearest_neighbor([52.51, 13.41]).unwrap();
        assert_eq!(nearest.id, berlin.id);

        let latitude_delta = 52.52f64 - 52.51;
        let longitude_delta = 13.40f64 - 13.41;
        let expected = latitude_delta.mul_add(latitude_delta, longitude_delta * longitude_delta);
        assert!((berlin.distance_2(&[52.51, 13.41]) - expected).abs() < 1e-12);
    }
}
