use tempfile::TempDir;

use nomad_sync::snapshot::SnapshotManager;

#[tokio::test]
async fn create_snapshot_produces_tarball() {
    let source_dir = TempDir::new().unwrap();
    let snapshot_dir = TempDir::new().unwrap();

    // Create some test files in the source
    tokio::fs::write(source_dir.path().join("world.dat"), "world data")
        .await
        .unwrap();
    tokio::fs::create_dir_all(source_dir.path().join("region"))
        .await
        .unwrap();
    tokio::fs::write(
        source_dir.path().join("region").join("r.0.0.mca"),
        "region data",
    )
    .await
    .unwrap();

    let mgr = SnapshotManager::new(snapshot_dir.path(), 3);
    let result = mgr.create_snapshot(source_dir.path()).await;
    assert!(
        result.is_ok(),
        "Snapshot creation failed: {:?}",
        result.err()
    );

    let snapshot_path = result.unwrap();
    assert!(snapshot_path.exists());
    assert!(snapshot_path
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("snapshot_"));
    assert!(snapshot_path
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .ends_with(".tar.gz"));
}

#[tokio::test]
async fn prune_respects_retention() {
    let source_dir = TempDir::new().unwrap();
    let snapshot_dir = TempDir::new().unwrap();

    tokio::fs::write(source_dir.path().join("data.txt"), "test")
        .await
        .unwrap();

    // Pre-create old snapshots with distinct names so we don't rely on timing
    for i in 0..3 {
        let name = format!("snapshot_20240101_00000{i}.tar.gz");
        tokio::fs::write(snapshot_dir.path().join(name), "fake")
            .await
            .unwrap();
    }

    // Now create one real snapshot — total will be 4 with retention=2
    let mgr = SnapshotManager::new(snapshot_dir.path(), 2);
    mgr.create_snapshot(source_dir.path()).await.unwrap();

    // Count .gz files in snapshot dir
    let mut count = 0;
    let mut dir = tokio::fs::read_dir(snapshot_dir.path()).await.unwrap();
    while let Some(entry) = dir.next_entry().await.unwrap() {
        if entry.path().extension().and_then(|e| e.to_str()) == Some("gz") {
            count += 1;
        }
    }

    assert_eq!(count, 2, "Should retain only 2 snapshots");
}

#[tokio::test]
async fn prune_no_removal_under_limit() {
    let source_dir = TempDir::new().unwrap();
    let snapshot_dir = TempDir::new().unwrap();

    tokio::fs::write(source_dir.path().join("data.txt"), "test")
        .await
        .unwrap();

    // Create 1 snapshot with retention=5 (well under limit)
    let mgr = SnapshotManager::new(snapshot_dir.path(), 5);
    mgr.create_snapshot(source_dir.path()).await.unwrap();

    let mut count = 0;
    let mut dir = tokio::fs::read_dir(snapshot_dir.path()).await.unwrap();
    while let Some(entry) = dir.next_entry().await.unwrap() {
        if entry.path().extension().and_then(|e| e.to_str()) == Some("gz") {
            count += 1;
        }
    }

    assert_eq!(count, 1, "No snapshots should be pruned");
}

#[tokio::test]
async fn snapshot_dir_created_if_missing() {
    let base_dir = TempDir::new().unwrap();
    let source_dir = TempDir::new().unwrap();
    let snapshot_dir = base_dir.path().join("nested").join("snapshots");

    tokio::fs::write(source_dir.path().join("data.txt"), "test")
        .await
        .unwrap();

    let mgr = SnapshotManager::new(&snapshot_dir, 3);
    let result = mgr.create_snapshot(source_dir.path()).await;
    assert!(result.is_ok());
    assert!(snapshot_dir.exists());
}
