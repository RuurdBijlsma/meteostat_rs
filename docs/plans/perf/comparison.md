# Meteostat 0.4.7 → 0.5.0 performance comparison

Both runs use the same harnesses on the same machine. The `pre-v2` numbers were
taken at commit `227a802` (0.4.7, bulk full-history downloads); the `post-v2`
numbers at `dbfb223` (0.5.0, per-year CSV downloads).

- Environment: `windows x86_64`, `rustc 1.100.0`, AMD64 Family 25 Model 33 (Zen 3).
- Raw data: `pre-v2.jsonl`, `post-v2.jsonl`, `pre-v2-criterion.txt`,
  `post-v2-criterion.txt`.
- Station `10637`, location `LatLon(50.038, 8.559)`, year 2023, 5 cold runs
  (fresh cache each), 20 warm runs (in-memory hits).

## Per-operation medians (`examples/perf_smoke.rs`)

| Operation | Pre (ms) | Post (ms) | Post min | Post max | Change | Cache bytes pre → post |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `new.cold` | 225.693 | 168.716 | 149.204 | 217.348 | -25% | 4,146,400 → 1,691,913 |
| `new.warm` | 23.547 | 12.802 | 12.397 | 17.123 | -46% | 4,146,400 → 1,691,913 |
| `hourly.station.cold` | 1009.447 | 122.996 | 103.599 | 129.593 | **-88%** | 16,822,597 → 1,867,299 |
| `hourly.location.cold` | 1040.147 | 108.142 | 99.665 | 135.996 | **-90%** | 16,822,597 → 1,867,299 |
| `daily.station.cold` | 135.953 | 74.139 | 61.613 | 93.441 | -45% | 4,900,376 → 1,707,941 |
| `daily.location.cold` | 139.404 | 88.375 | 66.156 | 93.511 | -37% | 4,900,376 → 1,707,941 |
| `monthly.station.cold` | 73.767 | 75.399 | 68.294 | 92.835 | +2% | 4,170,992 → 1,725,171 |
| `monthly.location.cold` | 74.074 | 81.115 | 77.869 | 97.114 | +10% | 4,170,992 → 1,725,171 |
| `hourly.station.warm` | <0.001 | 0.065 | 0.063 | 0.100 | 65 µs | – |
| `hourly.location.warm` | 0.002 | 0.078 | 0.073 | 0.143 | 76 µs | – |
| `daily.station.warm` | <0.001 | 0.066 | 0.063 | 0.105 | 66 µs | – |
| `daily.location.warm` | 0.001 | 0.090 | 0.073 | 0.137 | 89 µs | – |
| `monthly.station.warm` | 0.001 | 0.072 | 0.048 | 0.115 | 71 µs | – |
| `monthly.location.warm` | 0.003 | 0.079 | 0.072 | 0.099 | 76 µs | – |
| `hourly.filter_collect` | 2.942 | 0.919 | 0.883 | 2.219 | **-69%** | – |
| `daily.filter_collect` | 1.131 | 0.847 | 0.815 | 1.306 | -25% | – |
| `hourly.filter_collect_single` | 2.832 | 0.902 | 0.860 | 1.078 | **-68%** | – |
| `find_stations` | 0.002 | 0.007 | 0.006 | 0.010 | 7 µs | – |

Cold hourly/daily station ops label: **full history vs one year**. The old code
downloaded a station's entire hourly history; the new code downloads exactly
2023, so this is expected to dominate the table rather than any algorithmic win.

The cold cache byte counts include station metadata. New hourly 2023 is about
175 KB of parquet; the remaining ~1.69 MB is `stations.rkyv`. Old hourly history
was 15 MB of parquet for the same station.

## Criterion (`benches/meteostat.rs`, `--baseline pre-v2`)

| Benchmark | Pre | Post | Change |
| --- | ---: | ---: | ---: |
| `meteostat::new` | 26.0 ms | 11.5 ms | -56% |
| `meteostat.from_station.hourly` (cached) | 0.400 µs | 68.4 µs | 68 µs |
| `meteostat.from_station.hourly.year_range(2020,2024)` (cached) | n/a | 350 µs | new only |
| `meteostat.from_location.hourly` (cached) | 1.54 µs | 80.2 µs | 80 µs |
| `meteostat.from_location.daily` (cached) | 1.45 µs | 79.2 µs | 79 µs |
| `meteostat.from_location.monthly` (cached) | 1.48 µs | 78.4 µs | 78 µs |
| `meteostat.from_location.hourly+filter+collect` | 3.00 ms | 0.950 ms | -68% |
| `meteostat.from_location.daily+filter+collect` | 1.24 ms | 0.874 ms | -26% |
| `meteostat.from_location.monthly+filter+collect` | 1.04 ms | 1.145 ms | +11% |
| `meteostat.from_location.hourly+filter+collect_to_single_struct` | 3.04 ms | 0.937 ms | -69% |
| `meteostat.find_stations` | 2.06 µs | 6.80 µs | +230% |

## Reading the results

- **Cold requests are much faster for hourly** because only the requested year is
  downloaded: 1009 ms → 123 ms (-88%) for a station and 1040 ms → 108 ms (-90%)
  by location. Daily improves by a third to a half; monthly is unchanged within
  noise (it always was a single small file).
- **Cold metadata is cheaper**: `stations.parquet` (469 KB) replaces the old
  `stations/lite.json.gz` + heavier rkyv blob, cutting `new()` cold time by 25%
  and the on-disk cache by 59%.
- **Warm cached requests show the only real regression**: they were sub-µs when
  the crate just returned a cached lazy frame; now each call re-checks the cache
  file's age to honour the current-year 1 h TTL and monthly 24 h TTL. That check
  costs ~65–90 µs. It is still two orders of magnitude below a cold request and
  invisible next to any collect.
- **Actual queries got faster**: hourly filter+collect dropped 69%, daily 25%.
  Monthly filter+collect is 11% slower because the monthly file now also carries
  `txmn`/`txmx` and the year filter is applied to the full multi-decade file.
- **`find_stations` is 3.3× slower but still 7 µs**, because every call walks the
  new 15,735-station R-tree. At this size no optimisation is warranted.
- Multi-year fetches are the new overhead to watch: five cached hourly years
  concatenate in ~350 µs. That is lazy-plan work, not I/O; the cold cost is one
  request per year, by design.

No warm-cache or startup regression needs fixing before 0.5.0.
