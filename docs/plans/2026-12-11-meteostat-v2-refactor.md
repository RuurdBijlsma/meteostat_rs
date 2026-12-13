# Meteostat v2 data API refactor

Date: 2026-12-11
Crate: `meteostat` (`D:\Rust\meteostat_rs`)
Type: breaking refactor, major version bump (`0.4.7` → `0.5.0`)

## 1. Why this change is needed

The crate talks to the retired bulk interface at `https://bulk.meteostat.net/v2/...`.
Those files still answer, but they are frozen. The current provider API is
`https://data.meteostat.net/...`, which is organised per year and per station.

Evidence gathered on 2026-12-11:

| Old endpoint | Last usable row |
| --- | --- |
| `bulk.../v2/hourly/06240.csv.gz` | `2025-10-26` |
| `bulk.../v2/hourly/10384.csv.gz` | `2025-08-24` |
| `bulk.../v2/daily/10384.csv.gz` | `2026-03-18` |
| `bulk.../v2/monthly/10384.csv.gz` | `2025-09` |

At the same time the new API returns current data:

- `https://data.meteostat.net/hourly/2026/06356.csv.gz` contains
  `2026-12-11 12:00` = `7.0 °C`, 80 % RH, 23 km/h wind for Herwijnen.
  That is 5.4 km from the photo location that exposed the bug.
- `https://data.meteostat.net/hourly/2026/10384.csv.gz` returns 200.
- Historic years work too: `hourly/1990/10384.csv.gz`,
  `hourly/2015/06356.csv.gz`, `daily/1950/10384.csv.gz` all return 200.

Two independent failures exist in the current crate:

1. **Station filter rejects everything.** `StationLocator` reads
   `bulk.../v2/stations/lite.json.gz` (806 KB gzip, 15,931 stations). That
   inventory is stale. For `06356` it says hourly coverage ends `2025-06-03`,
   so a request for `2026-12-11` finds no station:
   ```
   No station within radius: 100 km, at position 51.8915055555556, 5.08181111111111
   ```
2. **Even without the filter the data is gone.** Fetching the nearest station
   produces `ExpectedSingleRow { actual: 0 }` because the old hourly files end
   in late 2025.

The station cache is also never refreshed (`StationLocator::new` only downloads
when the `.rkyv` file is missing), so once a user has the stale list it stays
stale forever. The current failure was reproduced from
`media_analyzer_rs::features::weather::get_weather_info`, which calls
`.required_data(RequiredData::SpecificDate(date))`.

## 2. What the new API looks like

### 2.1 Endpoints

| Data | URL | Size (observed) |
| --- | --- | --- |
| Hourly, one station/year | `https://data.meteostat.net/hourly/{year}/{station}.csv.gz` | 93–134 KB gzip |
| Daily, one station/year | `https://data.meteostat.net/daily/{year}/{station}.csv.gz` | 6–8 KB gzip |
| Monthly, one station, all years | `https://data.meteostat.net/monthly/{station}.csv.gz` | 21 KB gzip (10384) |
| Hourly, all stations/year | `https://data.meteostat.net/hourly/{year}.parquet` | ~1.06 GB (2025) |
| Daily, all stations/year | `https://data.meteostat.net/daily/{year}.parquet` | ~196 MB (2025) |
| Monthly, all stations | `https://data.meteostat.net/monthly.parquet` | ~153 MB |
| Stations | `https://data.meteostat.net/stations.parquet` | 469,532 bytes, 15,735 rows |
| Inventory | `https://data.meteostat.net/inventory.parquet` | 1,221,336 bytes, 766,540 rows |
| SQLite station DB | `https://data.meteostat.net/stations.db` | ~67 MB |
| Recent observations | `https://data.meteostat.net/observations.parquet` | ~3 MB |

The bulk Parquet files are deliberately **not** used: one station/date needs a
few KB, not gigabytes.

Climate normals are unsupported. Both
`https://data.meteostat.net/normals/{station}.csv.gz` and
`https://bulk.meteostat.net/v2/normals/{station}.csv.gz` return 404.
Normals support is removed from the crate.

A missing year returns HTTP 404 (for example `hourly/1900/10384.csv.gz`).
A year with no data for that station is simply absent. This is the most
reliable availability signal, so the plan treats it as authoritative.

### 2.2 CSV format

Files are gzip CSV **with a header row**. Columns vary per station and year.
Every value has a matching `*_source` column that must be ignored.

Observed headers:

```
hourly 10384:
year,month,day,hour,temp,temp_source,rhum,rhum_source,prcp,prcp_source,
snwd,snwd_source,wdir,wdir_source,wspd,wspd_source,wpgt,wpgt_source,
pres,pres_source,tsun,tsun_source,cldc,cldc_source,coco,coco_source

hourly 07147: no snwd, tsun, wpgt

daily 10384:
year,month,day,temp,temp_source,tmin,tmin_source,tmax,tmax_source,
rhum,rhum_source,prcp,prcp_source,snwd,snwd_source,wspd,wspd_source,
wpgt,wpgt_source,pres,pres_source,tsun,tsun_source,cldc,cldc_source

daily 06356: no snwd, tsun

monthly 10384:
year,month,temp,temp_source,tmin,tmin_source,tmax,tmax_source,
txmn,txmn_source,txmx,txmx_source,prcp,prcp_source,pres,pres_source,
tsun,tsun_source

monthly 06240: no tsun
```

Monthly semantics were checked against the old files. New `tmin`/`tmax` are the
mean daily minimum/maximum (10384 Sep 2025: 11.4/21.5, matching old
`tmin`/`tmax` 11.4/21.4). New `txmn`/`txmx` are absolute monthly extremes
(4.7/29.5), a new field pair. New monthly has no `wspd`.

### 2.3 HTTP caching

Observed headers:

| Resource | `Last-Modified` | `Cache-Control` |
| --- | --- | --- |
| `stations.parquet` | `Fri, 04 Dec 2026 18:05:58 GMT` | `max-age=86400` |
| `inventory.parquet` | `Mon, 07 Dec 2026 ...` | `max-age=86400` |
| current `hourly/2026/...` | `Fri, 11 Dec 2026 06:16:20 GMT` | `max-age=3600` |

All responses carry ETags. The plan uses the cache lifetimes above for local
cache freshness.

### 2.4 Station metadata

`stations.parquet` schema:

```
id: string not null
name: string not null
names: map<string,string>
country: string
region: string
latitude: double
longitude: double
elevation: int16
timezone: string
identifiers: map<string,string>
```

`stations/{station}.json` has the same metadata but **no inventory**; its
`identifiers` is a flat arbitrary map. The old `Station` struct cannot
deserialise either format (it expects camelCase `inventory` ranges and
`Identifiers { national, wmo, icao }`).

`inventory.parquet` schema:

```
station: string
provider: string
parameter: string
start: date32
end: date32
completeness: uint8
```

There is no `frequency` column. Provider names imply a source, not an output
frequency (`dwd_hourly`, `metar`, `ghcnd`, `dwd_monthly`, ...).

**Inventory filtering fails even with correct parsing.**
`daily/1990/06240.csv.gz` returns 200, yet `06240` has no daily-family provider
covering 1990 (`daily` starts 2026, `isd_lite` 2015, no `dwd_daily`). The merged
per-year files are built from more sources than the inventory rows expose.
Filtering on provider families would create false negatives, which is exactly
the bug we are removing.

## 3. Decisions

| Topic | Decision | Reason |
| --- | --- | --- |
| Data source | Per-station, per-year CSV | A single station/date needs ~100 KB, not 1 GB |
| Station metadata | `stations.parquet` parsed with Polars into a local rkyv cache | 0.47 MB, one request, no SQLite |
| Inventory filtering | **Removed** | Provider mapping is ambiguous and produces false negatives; actual per-year 404/200 is authoritative |
| `RequiredData` | **Removed** | Replaced by explicit `.year()` / `.year_range()` |
| `InventoryRequest` | **Removed** | No inventory to request |
| Climate normals | **Removed** | Endpoint 404s |
| Cache key | `(station, frequency, year)` | Per-year files are immutable after the year ends |
| Current-year freshness | 1 hour (hourly/daily), 24 hours (monthly, stations) | Matches `Cache-Control` |
| Cache migration | Version marker + one-time purge | Existing parquet files have the old schema and names |
| Default year | **Current UTC year** for hourly/daily; all years for monthly | Only sane default for a per-year endpoint; documented breaking change |
| Station fields | `id`, `name`, `country`, `region`, `latitude`, `longitude`, `elevation`, `timezone` | Everything `Station` actually needs; maps dropped |
| New weather fields | Keep what the new API provides: `cldc` (hourly/daily), `rhum` (daily), `txmn`/`txmx` (monthly) | "Built ground up for the new endpoints" |
| Dropped weather fields | `Hourly::dew_point`, `Daily::wind_direction`, `Monthly::wind_speed` | Absent from the new API |
| Region fallback | `data_from_location` tries up to 3 candidates by default | A 404 is cheap and is the real availability signal |

### Decisions to confirm during plan review

1. **Default year = current year.** A bare
   `.hourly().station(id).call()` now returns only the current UTC year,
   instead of all history. History requires `.year(..)` or `.year_range(..)`.
   The alternative is to make a year mandatory at compile time.
2. **Station maps dropped.** `Station.name` becomes a plain `String`; the
   translated `names` and `identifiers` maps are not exposed.
3. **New fields exposed.** `cloud_cover`, daily `relative_humidity`,
   `absolute_min_temperature`, `absolute_max_temperature` are added rather than
   discarding data the API returns.

## 4. Target public API

### 4.1 Hourly and daily

```rust
let hourly = client
    .hourly()
    .station("06356")
    .year(2026)                  // optional, default: current UTC year
    .call()
    .await?;

let history = client
    .daily()
    .location(LatLon(51.8667, 5.15))
    .year_range(2020, 2026)      // optional, overrides .year()
    .max_distance_km(50.0)       // location builder only
    .station_limit(3)            // location builder only
    .call()
    .await?;
```

`call()` downloads/parses each requested year once, caches one parquet file per
year, and returns a lazily concatenated frame. Filtering with
`get_at`, `get_range`, `get_for_period`, `collect_*` is unchanged.

### 4.2 Monthly

```rust
let monthly = client
    .monthly()
    .station("10384")
    .year_range(1991, 2020)      // optional; filters the single file in memory
    .call()
    .await?;
```

Monthly is one request per station for all years. `.year()` / `.year_range()`
only apply a lazy filter; no extra request is made.

### 4.3 Station search

```rust
let stations = client
    .find_stations()
    .location(LatLon(51.8915, 5.0818))
    .max_distance_km(100.0)
    .station_limit(3)
    .call();
```

No inventory argument. Results are the nearest stations, ordered by distance.
Callers fetch the year they need; a missing year is a typed error.

### 4.4 Removed names

Removed from the public API:

- `Meteostat::climate`, `ClimateClient`, `Climate`, `ClimateLazyFrame`
- `Frequency::Climate`
- `RequiredData`, `InventoryRequest`
- `Inventory`, `DateRange`, `YearRange`, `Identifiers`, `StationLocation`
- `Hourly::dew_point`, `Daily::wind_direction`, `Monthly::wind_speed`
- `MeteostatError::ClimateSingleDateError`

Breaking changes call for `0.5.0`.

## 5. Internal architecture

### 5.1 Module map

```
src/
  meteostat.rs               orchestration, builders, cache migration, clear methods
  stations/
    locate_station.rs        stations.parquet -> Vec<Station> -> RTree, 24h cache
  weather_data/
    data_loader.rs           URL, download, header-driven canonicalisation, parquet cache
    frame_fetcher.rs         per-year cache lookup, concat, in-memory cache
    error.rs                 NoData, parse errors
  clients/
    hourly_client.rs         .year()/.year_range()
    daily_client.rs          .year()/.year_range()
    monthly_client.rs        optional .year()/.year_range() output filter
  types/
    frequency.rs             Hourly/Daily/Monthly only
    station.rs               lean Station
    frequency_frames/        canonical-schema collectors
```

### 5.2 Station load

```rust
// types/station.rs
#[derive(
    Debug, Clone, PartialEq, Serialize, Deserialize, Archive, ArchiveSerialize, ArchiveDeserialize,
)]
pub struct Station {
    pub id: String,
    pub name: String,
    pub country: Option<String>,
    pub region: Option<String>,
    pub latitude: f64,
    pub longitude: f64,
    pub elevation: Option<i32>,
    pub timezone: Option<String>,
}
```

`StationLocator::new(cache_dir)`:

1. If `stations.rkyv` exists and its mtime is < 24 h old, decode it.
2. Otherwise GET `https://data.meteostat.net/stations.parquet`, collect it with
   Polars, select only the scalar columns, build `Vec<Station>`, write
   `stations.rkyv` atomically.
3. If decode fails, delete the cache and refetch instead of failing startup.
4. `RTree::bulk_load(stations)`.

`query(lat, lon, n_results, max_distance_km)` always uses the fast proximity
path. All filtered-heap code and `ordered-float` are deleted.

### 5.3 Weather data load

```rust
// weather_data/data_loader.rs
pub async fn get_frame(
    &self,
    station: &str,
    frequency: Frequency,
    year: Option<i32>, // Some for Hourly/Daily, None for Monthly
) -> Result<LazyFrame, WeatherDataError>;
```

URL and cache name:

```rust
fn url(frequency: Frequency, station: &str, year: Option<i32>) -> String {
    match frequency {
        Frequency::Hourly | Frequency::Daily => format!(
            "https://data.meteostat.net/{}/{}/{}.csv.gz",
            frequency, year.expect("year required"), station
        ),
        Frequency::Monthly => format!(
            "https://data.meteostat.net/monthly/{station}.csv.gz"
        ),
    }
}

fn cache_file(frequency: Frequency, station: &str, year: Option<i32>) -> String {
    match frequency {
        Frequency::Hourly | Frequency::Daily => format!(
            "{}-{}-{}.parquet",
            frequency, station, year.expect("year required")
        ),
        Frequency::Monthly => format!("monthly-{station}.parquet"),
    }
}
```

Freshness:

```text
Hourly/Daily, year == current UTC year -> refetch if mtime older than 1 hour
Hourly/Daily, past year                -> never refetch
Monthly                                -> refetch if mtime older than 24 hours
```

A 404 maps to `WeatherDataError::NoData { station, frequency, year }`.
Every parse error carries station/frequency/year context.

### 5.4 Header-driven canonicalisation

Do not use a fixed positional schema; it cannot cope with missing columns.
Read the CSV with its header, then project to the canonical schema with a
`select` built from the actual column set:

```rust
fn field(df_columns: &HashSet<&str>, source: &str, target: &str, dtype: DataType) -> Expr {
    if df_columns.contains(source) {
        col(source).cast(dtype).alias(target)
    } else {
        lit(NULL).cast(dtype).alias(target)
    }
}
```

Canonical schemas (this is the contract with the frame wrappers):

| Frequency | Canonical columns (type) |
| --- | --- |
| Hourly | `datetime` (Datetime ms), `temp`, `rhum`, `prcp`, `snow`, `wdir`, `wspd`, `wpgt`, `pres`, `tsun`, `cldc`, `coco` |
| Daily | `date` (Date), `tavg`, `tmin`, `tmax`, `rhum`, `prcp`, `snow`, `wspd`, `wpgt`, `pres`, `tsun`, `cldc` |
| Monthly | `year`, `month`, `tavg`, `tmin`, `tmax`, `txmn`, `txmx`, `prcp`, `pres`, `tsun` |

Source mapping:

| New CSV | Canonical | Struct field | Notes |
| --- | --- | --- | --- |
| `year,month,day,hour` | `datetime` | `Hourly::datetime` | hourly |
| `year,month,day` | `date` | `Daily::date` | daily |
| `temp` | `temp` (hourly), `tavg` (daily/monthly) | `temperature` / `average_temperature` | |
| `tmin`, `tmax` | same | `minimum/maximum_temperature` | |
| `txmn`, `txmx` | same | `absolute_min/maximum_temperature` | new |
| `rhum` | same | `relative_humidity` | new on daily |
| `prcp` | same | `precipitation` | |
| `snwd` | `snow` | `snow` | renamed |
| `wdir` | same | `wind_direction` | hourly only |
| `wspd` | same | `wind_speed` | no monthly |
| `wpgt` | same | `peak_wind_gust` | |
| `pres` | same | `pressure` | |
| `tsun` | same | `sunshine_minutes` | |
| `cldc` | same | `cloud_cover` | new |
| `coco` | same | `condition` | hourly only |
| `*_source` | dropped | — | never cached |

The canonical frame is written to parquet once. Frame wrappers keep reading the
same column names (`temp`, `tavg`, `snow`, ...), so collectors only need the
new/removed fields.

### 5.5 Fetch and concat

```rust
// weather_data/frame_fetcher.rs
pub async fn get_cache_lazyframe(
    &self,
    station: &str,
    frequency: Frequency,
    years: Option<YearSpan>, // None = all (monthly only)
) -> Result<LazyFrame, WeatherDataError>;
```

- Hourly/daily: loop `start..=end`, call `loader.get_frame(.., Some(year))`,
  `scan_parquet` each cached file, `polars::prelude::concat` the lazy frames.
- Monthly: one `loader.get_frame(.., None)`; if `years` is `Some`, apply
  `col("year").is_between(start, end)` lazily.
- In-memory cache key becomes `(station, Frequency, Option<i32>)`. Monthly uses
  `None`; hourly/daily use the year.

Missing-year semantics:

- `.year(y)` is strict. A 404 is `NoData { year: Some(y) }`.
- `.year_range(a, b)` is lenient: a 404 skips that year, because stations
  commonly start long after the requested start. If every year is missing,
  return `NoData { year: None }`.
- Only 404 is skipped. Network and parse errors abort the request.
- For a single year, the location fallback moves to the next candidate
  station. For a range, it tries the next candidate only if every year 404s.

`YearSpan` is a small internal type:

```rust
#[derive(Debug, Clone, Copy)]
pub(crate) struct YearSpan { pub start: i32, pub end: i32 }
```

Validate `start <= end` in the client builder and return
`MeteostatError::InvalidYearRange { start, end }`.

### 5.6 Cache migration

Add `src/utils.rs`:

```rust
const CACHE_VERSION: &str = "2";

pub async fn migrate_cache(cache_dir: &Path) -> Result<(), io::Error>;
```

Called from `Meteostat::with_cache_folder` after the directory exists:

1. Read `cache_version`. If it equals `2`, do nothing.
2. Otherwise delete these files in the cache directory:
   - `stations_lite.rkyv`, `stations.rkyv`
   - any `*.parquet` whose name starts with `hourly-`, `daily-`,
     `monthly-`, `climate-`, or `normals-`
3. Write `cache_version` with `2`.

Old files are not read by the new code even if the purge fails, so a failed
purge cannot poison results. The purge is best-effort per file; return an error
only if the marker cannot be written.

`clear_weather_data_cache_per_station(station, frequency)` removes every file
starting with `{frequency}-{station}-` (all years) plus matching in-memory keys.
The trailing dash matters: clearing `0624` must not delete `06240`. For monthly
the exact file is `monthly-{station}.parquet`.
`clear_station_list_cache` removes `stations.rkyv`.
`clear_weather_data_cache` keeps deleting every `*.parquet`.

### 5.7 Error additions

```rust
// weather_data/error.rs
#[error("No {frequency} data for station '{station}' in {year:?}")]
NoData {
    station: String,
    frequency: Frequency,
    year: Option<i32>,
},

// error.rs
#[error("Invalid year range: {start}..{end}")]
InvalidYearRange { start: i32, end: i32 },
```

## 6. File-by-file work

### Delete

- `src/clients/climate_client.rs`
- `src/types/frequency_frames/climate_frame.rs`
- `src/types/rkyv_datetime.rs`
- `src/clients/mod.rs` climate export
- `src/types/mod.rs` `rkyv_datetime` module
- `src/lib.rs` climate and inventory exports/tests

### Rewrite

- `src/types/frequency.rs`: remove `Climate`, `RequiredData`; keep
  `path_segment` and `Display`.
- `src/types/station.rs`: lean `Station`, keep `StationWithDistance` and RTree
  impls.
- `src/stations/locate_station.rs`: parquet loader, 24 h cache, fast-only query.
- `src/stations/error.rs`: remove `JsonParse`; keep rkyv/network errors; add
  Polars parse errors if needed.
- `src/weather_data/data_loader.rs`: new URLs, year-aware cache, header-driven
  canonicalisation.
- `src/weather_data/frame_fetcher.rs`: year-aware keys, concat, freshness.
- `src/weather_data/error.rs`: remove dead variants, add `NoData`.
- `src/clients/{hourly,daily,monthly}_client.rs`: year builders, no
  `RequiredData`.
- `src/meteostat.rs`: remove climate/inventory; add year plumbing, location
  fallback default 3, cache migration, clear methods.
- `src/error.rs`: remove climate error, add `InvalidYearRange`.
- `src/utils.rs`: add `migrate_cache`.

### Field updates in frame wrappers

- `hourly_frame.rs`: remove `dew_point` (drop `dwpt` series), add
  `cloud_cover` (`cldc`).
- `daily_frame.rs`: remove `wind_direction` (drop `wdir` series), add
  `relative_humidity` (`rhum`) and `cloud_cover` (`cldc`).
- `monthly_frame.rs`: remove `wind_speed` (drop `wspd` series), add
  `absolute_min_temperature` (`txmn`) and `absolute_max_temperature` (`txmx`).

### Update

- `README.md`, `lib.rs` docs, examples (`basic_use.rs`,
  `get_weather_at_date.rs`, `find_stations.rs`, `graph_data.rs` if affected).
- `Cargo.toml`: remove `serde_json` and `ordered-float`; keep `rkyv`.
- `benches/meteostat.rs`.

## 7. Performance baseline and comparison

The refactor changes both the amount of data fetched and the code path, so the
plan records a **pre-refactor baseline** before touching `src/`. Without it,
"the new version is faster" is an opinion.

### 7.1 What gets measured

| Metric | Why |
| --- | --- |
| `Meteostat::new`, warm | Station cache decode + R-tree build |
| `Meteostat::new`, cold | First-run station metadata download and parse |
| Hourly/daily/monthly by station, cold | First request: download + parse + cache write |
| Hourly/daily/monthly by location, cold | Station lookup plus the above |
| Hourly/daily/monthly, warm | Cache scan and in-memory frame hit |
| `+filter+collect` for one day/year | End-to-end query after caching |
| `find_stations` | R-tree query with the old inventory path vs the new fast path |
| Cache directory size per operation | Disk impact of full-history files vs per-year files |

### 7.2 How the baseline is captured

- Run on the current `0.4.7` commit, before any refactor commit.
- Release profile, same machine, same network, cache cleared between cold runs.
- `examples/perf_smoke.rs` times each operation with `std::time::Instant`,
  writes JSON with `op`, `runs_ms`, `median_ms`, and `cache_bytes`.
  Each cold run uses a fresh `tempfile::tempdir()` as the cache folder.
  5 runs per cold operation; report median and min/max.
- Warm numbers come from Criterion:
  `cargo bench --bench meteostat -- --save-baseline pre-v2`.

Criterion benchmark IDs must stay stable across the refactor so the comparison
works. Do not rename `meteostat::new`, `meteostat.from_location.hourly`, etc.
Climate IDs are removed because the feature is removed.

### 7.3 Apples-to-apples caveats

- Old `hourly().station(id).call()` downloads the **entire station history** in
  one request. New `hourly().station(id).year(2023)` downloads **one year**.
  The cold numbers therefore compare "full history vs one year", which is the
  real user-visible change, not a pure implementation improvement. Report it
  with that label.
- Old `find_stations` ran inventory filtering; new `find_stations` does not.
  The comparison shows the cost of the removed feature.
- There is no old counterpart for a multi-year range. Measure the new
  `.year_range(2020, 2024)` separately and label it "new only".
- Monthly old and new both fetch one file per station, so that comparison is
  close to like-for-like.
- Network variance dominates cold numbers. Use medians of 5 runs and keep the
  raw JSON, not just a summary.

### 7.4 Deliverable

`docs/plans/perf/` gets:

- `pre-v2.jsonl` (baseline, committed before the refactor)
- `pre-v2-criterion.txt` (Criterion baseline output, since `target/` is not
  committed)
- `post-v2.jsonl` (after task 11)
- `post-v2-criterion.txt`
- `comparison.md` with a table like:

```text
operation                     pre-v2        post-v2       note
new.cold                      ...           ...           station metadata
hourly.station.cold           ...           ...           full history vs 1 year
hourly.location.cold          ...           ...           includes lookup
hourly.warm                   ...           ...           cache hit
hourly.filter_collect         ...           ...           one day
find_stations                 ...           ...           inventory vs none
cache_bytes.hourly            ...           ...           1 station
```

## 8. Implementation tasks

Task 0 and tasks 1 and 10–12 are independently green and should each end with
`cargo test` + `cargo clippy --all-targets` and one commit.

Tasks 2–9 are one breaking change: removing `RequiredData` breaks the locator,
clients, and `Meteostat` call sites at the same time. Execute them on one
branch. Intermediate commits are expected not to compile; run the full suite
at the end of task 9. If you require every commit to be green, squash tasks
2–9 into a single commit.

### Task 0 — Capture the pre-refactor baseline

Do this **before touching `src/`**. This commit only adds a measurement
harness and recorded numbers.

Files: `examples/perf_smoke.rs`, `docs/plans/perf/pre-v2.jsonl`.

1. Record the environment as the first JSON line of
   `docs/plans/perf/pre-v2.jsonl`:
   `{"op":"env","commit":"...","rustc":"...","os":"...","cpu":"...","date":"..."}`.
2. Add `examples/perf_smoke.rs` using the **old** API. It runs these ops:
   - `new.cold`: fresh `tempdir`, time `Meteostat::with_cache_folder`.
   - `new.warm`: reuse one `with_cache_folder` instance, time 20 constructions.
   - `{hourly,daily,monthly}.station.cold`: station `"10637"`, create the
     client untimed with a fresh tempdir, time `.station(..).call().await`.
     Do **not** add `RequiredData` here: the old API has no year selector, so
     this measures its real behaviour, a full-history fetch.
   - `{hourly,daily,monthly}.location.cold`: location `(50.038, 8.559)`,
     same pattern.
   - `{hourly,daily,monthly}.warm`: one persistent cache dir, time 20 calls.
   - `{hourly,daily}.filter_collect`: `.call()`, then `.get_range` for one
     day (`2023-10-26` hourly, `2023-01-01..2023-12-31` daily), then
     `.frame.collect()`.
   - `hourly.filter_collect_single`: `.call()`, `.get_at(2023-10-26T00:00:00Z)`,
     `.collect_single_hourly()`. This is the `media_analyzer` path.
   - `find_stations`: `.location((50.038, 8.559))`, `.station_limit(3)`,
     `.inventory_request(InventoryRequest::new(Frequency::Hourly,
     RequiredData::FullYear(2020)))`.
3. After each cold op, walk the temp cache dir and record `cache_bytes`.
4. 5 runs per cold op, 20 per warm op. Print one JSON object per line:
   `{"op": "...", "runs_ms": [...], "median_ms": ..., "cache_bytes": ...}`.
5. Run `cargo run --release --example perf_smoke > docs/plans/perf/pre-v2.jsonl`.
6. Run `cargo bench --bench meteostat -- --save-baseline pre-v2` and save the
   Criterion output next to it (`pre-v2-criterion.txt`).

Criterion IDs created here are the stable IDs the refactor must keep.

Commit: `bench: capture pre-refactor performance baseline`

### Task 1 — Cache migration

Files: `src/utils.rs`, `src/meteostat.rs`.

1. Add `migrate_cache` and `CACHE_VERSION`.
2. Call it from `with_cache_folder`.
3. Unit test with `tempfile::tempdir`:
   - create `stations_lite.rkyv`, `hourly-06240.parquet`, `monthly-06240.parquet`,
     `keep.txt`
   - run `migrate_cache`
   - assert legacy files gone, `keep.txt` remains, marker contains `2`
   - run again and assert idempotent.

Commit: `refactor(cache): migrate and invalidate pre-v2 cache files`

### Task 2 — Lean station model

Files: `src/types/station.rs`, `src/types/mod.rs`.

1. Replace `Station` with the scalar fields from §5.2.
2. Delete `Inventory`, `DateRange`, `YearRange`, `Identifiers`,
   `StationLocation`.
3. Update RTree impls to flattened lat/lon.
4. Add a unit test that builds a `Station` and checks the RTree distance.

Commit: `refactor(station): replace bulk inventory model with v2 metadata`

### Task 3 — Station parquet loader

Files: `src/stations/locate_station.rs`, `src/stations/error.rs`.

1. Replace `DATA_URL` with `https://data.meteostat.net/stations.parquet`.
2. Download the parquet bytes to a temp file, `scan_parquet` it, select
   `id,name,country,region,latitude,longitude,elevation,timezone`, collect,
   build `Vec<Station>`, then delete the temp file.
3. Cache to `stations.rkyv`; refresh if mtime >= 24 h; refetch on decode error.
4. Replace `query` with `query(lat, lon, n_results, max_distance_km)`.
5. Delete the filtered heap, `RequiredData`, `StationCandidate`,
   `station_meets_criteria`, and `ordered-float`.
6. Update tests: no-inventory query still returns sorted results; tight radius
   returns empty; Berlin returns stations.
7. Add a network-free unit test that builds a `DataFrame` with the selected
   columns and asserts the `DataFrame -> Vec<Station>` conversion.

Commit: `refactor(stations): load v2 stations.parquet with a 24h cache`

### Task 4 — Loader URLs and cache names

Files: `src/weather_data/data_loader.rs`.

1. Add
   `fn url(frequency, station, year) -> String` and
   `fn cache_file(frequency, station, year) -> String` exactly as §5.3.
2. Make them `pub(crate)` so tests can call them.
3. Unit tests for all three frequencies, including `year = None` for monthly.

Commit: `feat(loader): target data.meteostat.net per-year endpoints`

### Task 5 — Header-driven canonicalisation

Files: `src/weather_data/data_loader.rs`.

1. Replace fixed `Schema` + positional parse with header CSV + `select`.
2. Implement the canonical mapping from §5.4 in a pure blocking function
   `fn canonicalise_csv(bytes: &[u8], frequency: Frequency) -> Result<DataFrame, ...>`
   so it is testable without a network call.
3. Keep gzip streaming and atomic parquet writes.
4. Unit tests call `canonicalise_csv` with inline CSV bytes (no network):
   - hourly with all columns → datetime and ints correct
   - hourly without `tsun`/`wpgt`/`snwd` → null columns, no error
   - daily without `snwd`/`tsun` and with `rhum`/`cldc` → correct canonical schema
   - monthly without `tsun` and with `txmn`/`txmx` → correct
   - a `*_source` column never appears in the result.

Commit: `feat(loader): canonicalise variable v2 CSV headers`

### Task 6 — Year-aware fetch

Files: `src/weather_data/frame_fetcher.rs`, `src/weather_data/error.rs`.

1. Add `YearSpan`.
2. Change `get_cache_lazyframe` to take `years: Option<YearSpan>`.
3. Implement per-year loop + lazy `concat`; monthly filter.
4. In-memory key includes `Option<i32>`.
5. Freshness: current year 1 h, past years immutable, monthly 24 h. Put the
   decision in a pure `fn is_stale(modified: SystemTime, frequency, year, now) -> bool`.
6. Unit tests with a temp cache dir and parquet files written from in-code
   DataFrames:
   - two years concatenate to the expected row count
   - a range with a missing middle year skips it; an all-missing range is `NoData`
   - monthly filter selects the requested years
   - `is_stale` boundaries: 59/61 minutes for the current year, 23/25 hours
     for monthly, never for a past hourly/daily year
   - `clear_cache(station, frequency)` removes all years and leaves `06240`
     intact when clearing `0624`.

Commit: `feat(cache): fetch and cache hourly/daily data per year`

### Task 7 — Frame field changes

Files: `src/types/frequency_frames/{hourly,daily,monthly}_frame.rs`.

1. Drop/rename fields per §5.4.
2. Update `dataframe_to_*_vec` to read the canonical columns only.
3. Update in-code test frames (`get_test_*_frame`) to the canonical schema.
4. Tests assert the new fields and that old columns are absent.

Commit: `refactor(frames): align rows with the v2 observation fields`

### Task 8 — Clients and year selection

Files: `src/clients/{hourly,daily,monthly}_client.rs`,
`src/meteostat.rs`.

1. Add `year: Option<i32>` and `year_range: Option<(i32, i32)>` builder args.
2. Resolve: `year_range` wins over `year`; hourly/daily default to
   `Utc::now().year()`; monthly default to `None`.
3. Pass `Option<YearSpan>` through `data_from_station` / `data_from_location`.
4. `data_from_location` default `station_limit` becomes 3.
5. Update doc examples and compile-only doctests.

Commit: `feat(api): select years for hourly and daily requests`

### Task 9 — Remove climate and inventory

Files: `src/meteostat.rs`, `src/error.rs`, `src/lib.rs`,
`src/clients/mod.rs`, `src/types/mod.rs`, `src/types/frequency.rs`,
`src/types/station.rs`, deleted files.

1. Delete the climate client/frame/exports and `Frequency::Climate`.
2. Delete `RequiredData`, `InventoryRequest`, inventory types.
3. Delete `ClimateSingleDateError`.
4. Update tests that used climate/inventory.
5. Update `examples/perf_smoke.rs` so it compiles against the new API. Keep
   the same op names; final numbers are still taken in task 11.
6. `cargo check --all-targets` must pass with the new public surface.

Commit: `refactor!: drop climate normals and inventory filtering`

(Breaking-change commit; keep it separate so the diff is reviewable.)

### Task 10 — Docs and examples

Files: `README.md`, `src/lib.rs`, `examples/*`.

1. Rewrite the README endpoint/usage sections with `.year()` examples.
2. Show the per-year cache layout and the 0.5.0 migration note.
3. Remove climate/inventory examples.
4. Update the example JSON snapshot (no `dew_point`, `wind_direction` for
   daily, `wind_speed` for monthly).

Commit: `docs: document the v2 per-year API`

### Task 11 — Benchmarks

Files: `benches/meteostat.rs`.

1. Remove both climate benches.
2. Add `.year(2023)` to hourly and daily benches, including
   `+filter+collect` and single-struct benches.
3. Remove `InventoryRequest` from `find_stations`.
4. Add one bench:
   `meteostat.from_station.hourly.year_range(2020,2024)` to guard multi-year
   concat overhead. Label it "new only" in the comparison.
5. Keep every surviving Criterion ID identical to task 0.
6. Verify `examples/perf_smoke.rs` still has the **same op names**:
   `.year(2023)` on hourly/daily, `.year(2023)` on monthly as an output filter,
   and no inventory argument for `find_stations`. It was made to compile in
   task 9; adjust only if the op set changed.
7. Run `cargo run --release --example perf_smoke > docs/plans/perf/post-v2.jsonl`.
8. Run `cargo bench --bench meteostat -- --baseline pre-v2` and save
   `docs/plans/perf/post-v2-criterion.txt`.
9. Write `docs/plans/perf/comparison.md` from the pre/post JSONL:
   median, min, max, and cache bytes per op. Label "full history vs one year"
   for hourly/daily cold station ops.
10. `cargo bench --no-run` must pass.

Commit: `bench: measure v2 requests and record the pre/post comparison`

### Task 12 — Verification and release

1. `cargo fmt --all`.
2. `cargo clippy --all-targets -- -D warnings`.
3. `cargo test -- --nocapture`.
4. Run a manual smoke test against the real API:
   - `hourly().station("06356").year(2026)` contains a row for
     `2026-12-11` (Herwijnen).
   - `daily().station("10384").year(2026)` and
     `monthly().station("10384")` return data.
   - `hourly().station("10384").year(1900)` returns `NoData`.
   - `find_stations` near `(51.8915, 5.0818)` returns `06356`.
5. Review `docs/plans/perf/comparison.md`. Investigate any warm-cache or
   startup regression before releasing; cold numbers are expected to differ
   because the old code fetched full history.
6. Bump `Cargo.toml` to `0.5.0`; update `CHANGELOG` if present.
7. `cargo publish --dry-run`.

Commit: `chore: release 0.5.0`

## 9. Downstream migration

### `media_analyzer_rs/src/features/weather.rs`

- Remove `RequiredData` import.
- Replace
  `.required_data(RequiredData::SpecificDate(date))`
  with `.year(date.year())`.
- Keep the existing behaviour where a missing hourly row becomes
  `hourly: None`.

### Photos server

- `crates/libs/common_services/src/database/tables/media_item/weather.rs`
  currently reads `hourly.dew_point`. The field is gone; store `None` so the
  existing database column keeps old rows but new rows are null.
- Bump the `meteostat` dependency in every workspace manifest.
- Bump `media_analyzer_rs`.
- Re-run weather enrichment for affected media items. Existing weather rows do
  not self-heal; they must be recomputed.

## 10. Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| Per-year default changes results silently | Documented; covered by tests and README; review decision §3 |
| Many-year `.year_range(1950, 2026)` downloads 77 hourly files | Explicit caller choice; one request per year; no hidden history fetch |
| Current-year file changes hourly | 1 h TTL; past years immutable |
| A station has no data for the requested year | Typed `NoData`; single-year location lookup tries up to 3 nearby stations |
| A range starts before a station's records | Range requests skip 404 years; only an all-missing range errors |
| Metadata schema changes upstream | Header/column selection is explicit; unknown columns ignored; maps not parsed |
| Old cache files pollute results | `cache_version = 2` purge on first startup |
| Race between concurrent fetches for one year | Existing atomic temp-file write + "if exists, keep" pattern |
| Dropped `Station` map fields break consumers | Breaking release; downstream code uses station `id` only |

## 11. Definition of done

- No reference to `bulk.meteostat.net`, `stations/lite.json.gz`, inventory,
  climate, or `RequiredData` remains in `src/`, tests, examples, or benches.
- All weather requests use `data.meteostat.net`.
- Hourly/daily cache files are per station and year; monthly is one file.
- Old cache files are purged exactly once via `cache_version`.
- The crate passes fmt, clippy with `-D warnings`, tests, and
  `cargo publish --dry-run`.
- A fresh `Meteostat::new()` followed by
  `.hourly().station("06356").year(2026)` returns current Herwijnen data.
