use chrono::{Datelike, TimeZone, Utc};
use meteostat::{LatLon, Meteostat, MeteostatError};
use std::env;

fn main() -> Result<(), MeteostatError> {
    configure_polars_display();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), MeteostatError> {
    let client = Meteostat::new().await?;
    let datetime = Utc.with_ymd_and_hms(2025, 1, 10, 14, 15, 0).unwrap();

    let data = client
        .hourly()
        .location(LatLon(38.0290805555556, 14.0400277777778))
        .year(datetime.year())
        .max_distance_km(100.0)
        .call()
        .await?
        .frame
        .collect()?;

    println!("{:#?}", data);

    Ok(())
}

fn configure_polars_display() {
    // SAFETY: called from `main` before the Tokio runtime starts, so no other
    // threads are alive to read the environment concurrently.
    unsafe {
        // show every column
        env::set_var("POLARS_FMT_MAX_COLS", "-1");
        // show 20 rows
        env::set_var("POLARS_FMT_MAX_ROWS", "20");
    }
}
