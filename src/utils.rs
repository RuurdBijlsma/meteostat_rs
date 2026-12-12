use std::io;
use std::path::{Path, PathBuf};

const CACHE_DIR_NAME: &str = "meteostat_rs_cache";
const CACHE_VERSION: &str = "2";
const CACHE_VERSION_FILE: &str = "cache_version";
const LEGACY_CACHE_PREFIXES: [&str; 5] = ["hourly-", "daily-", "monthly-", "climate-", "normals-"];

pub fn get_cache_dir() -> Result<PathBuf, io::Error> {
    dirs::cache_dir()
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "Error getting cache dir."))
        .map(|p| p.join(CACHE_DIR_NAME))
}

/// Purges cache files written by the pre-0.5 (bulk API) crate, once.
///
/// The `cache_version` marker makes this a one-time operation: new parquet files
/// share the `hourly-`/`daily-` prefixes but must not be deleted on later starts.
pub async fn migrate_cache(cache_dir: &Path) -> Result<(), io::Error> {
    let marker = cache_dir.join(CACHE_VERSION_FILE);
    match tokio::fs::read_to_string(&marker).await {
        Ok(version) if version.trim() == CACHE_VERSION => return Ok(()),
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }

    let mut entries = tokio::fs::read_dir(cache_dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let legacy_station = matches!(name.as_ref(), "stations_lite.rkyv" | "stations.rkyv");
        let legacy_parquet = name.ends_with(".parquet")
            && LEGACY_CACHE_PREFIXES
                .iter()
                .any(|prefix| name.starts_with(prefix));
        if legacy_station || legacy_parquet {
            // Best effort: the new code never reads these files anyway, so a
            // failed deletion cannot poison results.
            let _ = tokio::fs::remove_file(entry.path()).await;
        }
    }

    tokio::fs::write(marker, CACHE_VERSION).await
}

pub async fn ensure_cache_dir_exists(path: &Path) -> Result<(), io::Error> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => {
            if !metadata.is_dir() {
                return Err(io::Error::new(io::ErrorKind::NotFound, "Not a directory"));
            }
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            tokio::fs::create_dir_all(path).await?;
            Ok(())
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn migrate_cache_purges_legacy_files_once() -> Result<(), io::Error> {
        let dir = tempdir().unwrap();
        let cache = dir.path();

        for legacy in [
            "stations_lite.rkyv",
            "stations.rkyv",
            "hourly-06240.parquet",
            "daily-06240.parquet",
            "monthly-06240.parquet",
            "climate-06240.parquet",
            "normals-06240.parquet",
        ] {
            tokio::fs::write(cache.join(legacy), b"old").await?;
        }
        tokio::fs::write(cache.join("keep.txt"), b"keep").await?;

        migrate_cache(cache).await?;

        for legacy in [
            "stations_lite.rkyv",
            "stations.rkyv",
            "hourly-06240.parquet",
            "daily-06240.parquet",
            "monthly-06240.parquet",
            "climate-06240.parquet",
            "normals-06240.parquet",
        ] {
            assert!(!cache.join(legacy).exists(), "{legacy} should be purged");
        }
        assert!(cache.join("keep.txt").exists(), "unrelated files stay");
        assert_eq!(
            tokio::fs::read_to_string(cache.join("cache_version")).await?,
            "2"
        );

        // The marker makes the purge one-time: a later legacy-named file survives.
        tokio::fs::write(cache.join("hourly-legacy.parquet"), b"late").await?;
        migrate_cache(cache).await?;
        assert!(cache.join("hourly-legacy.parquet").exists());
        Ok(())
    }
}
