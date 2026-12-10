//! Utilities for resolving and validating the layout of backup archives, including flat manifests and hourly folders.

use kafka_backup_core::{
    backup::folders,
    storage::{get_if_exists, StorageBackend},
};

use crate::{Error, Result};

pub(super) async fn resolve_hourly_folders(
    storage: &dyn StorageBackend,
    backup_id: &str,
    requested: Option<bool>,
) -> Result<bool> {
    let flat = if requested != Some(true) {
        get_if_exists(storage, &format!("{backup_id}/manifest.json"))
            .await
            .map_err(|error| {
                Error::storage(format!(
                    "Cannot read manifest for backup '{backup_id}': {error}"
                ))
            })?
            .is_some()
    } else {
        false
    };
    let hourly = if requested != Some(false) {
        has_hourly_folders(storage, backup_id).await?
    } else {
        false
    };

    match (flat, hourly) {
        (true, false) => Ok(false),
        (false, true) => Ok(true),
        (true, true) => Err(Error::config(format!(
            "Backup '{backup_id}' has both a flat manifest and hourly folders; set spec.hourlyFolders explicitly"
        ))),
        (false, false) => {
            let layout = match requested {
                Some(true) => "hourly",
                Some(false) => "flat",
                None => "flat or hourly",
            };
            Err(Error::BackupNotFound(format!(
                "No {layout} archive found for backup '{backup_id}'"
            )))
        }
    }
}

pub(super) async fn has_hourly_folders(
    storage: &dyn StorageBackend,
    backup_id: &str,
) -> Result<bool> {
    folders::read_index(storage, backup_id)
        .await
        .map(|entries| !entries.is_empty())
        .map_err(|error| {
            Error::storage(format!(
                "Cannot read hourly folders for backup '{backup_id}': {error}"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_backup_core::storage::{create_backend, StorageBackendConfig};

    #[tokio::test]
    async fn detects_archives_by_id_and_requires_an_override_only_for_mixed_layouts() {
        let storage = create_backend(&StorageBackendConfig::Memory).unwrap();
        let storage = storage.as_ref();
        for key in [
            "older/manifest.json",
            "latest/2026-12-10-04-00-00/manifest.json",
            "latest/2026-12-10-05-00-00/manifest.json",
        ] {
            storage.put(key, b"{}".to_vec().into()).await.unwrap();
        }

        assert!(!resolve_hourly_folders(storage, "older", None)
            .await
            .unwrap());
        assert!(resolve_hourly_folders(storage, "latest", None)
            .await
            .unwrap());
        assert!(matches!(
            resolve_hourly_folders(storage, "latest", Some(false)).await,
            Err(Error::BackupNotFound(_))
        ));
        assert!(matches!(
            resolve_hourly_folders(storage, "missing", None).await,
            Err(Error::BackupNotFound(_))
        ));

        storage
            .put("latest/manifest.json", b"{}".to_vec().into())
            .await
            .unwrap();
        assert!(matches!(
            resolve_hourly_folders(storage, "latest", None).await,
            Err(Error::Config(_))
        ));
        assert!(!resolve_hourly_folders(storage, "latest", Some(false))
            .await
            .unwrap());
        assert!(resolve_hourly_folders(storage, "latest", Some(true))
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn corrupt_hourly_metadata_does_not_silently_select_flat() {
        let storage = create_backend(&StorageBackendConfig::Memory).unwrap();
        let storage = storage.as_ref();
        storage
            .put("backup/manifest.json", b"{}".to_vec().into())
            .await
            .unwrap();
        storage
            .put("backup/folders.json", b"not-json".to_vec().into())
            .await
            .unwrap();

        assert!(matches!(
            resolve_hourly_folders(storage, "backup", None).await,
            Err(Error::Storage(_))
        ));
    }
}
