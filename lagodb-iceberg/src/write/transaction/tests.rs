use std::collections::HashMap;
use std::convert::Infallible;
use std::rc::Rc;
use std::sync::Arc;

use iceberg_lite::overlay::DeleteFileIdentity;
use iceberg_lite::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Struct,
};

use super::action_log::CommitAction;
use super::{StagedWrite, TableActionLog, TablePropertyUpdate};
use crate::write::delete::WrittenDeleteFile;

type TestActionLog = TableActionLog<Infallible, String>;

#[test]
fn combined_delta_keeps_only_data_after_last_truncate() {
    let mut actions = TestActionLog::default();
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("before.parquet")], Vec::new(), None)
            .unwrap(),
    );
    actions.stage_truncate("metadata-v1.json".to_owned(), 0);
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("after.parquet")], Vec::new(), None)
            .unwrap(),
    );

    let delta = actions.combined_delta().unwrap().unwrap();
    assert!(delta.truncates_base());
    assert_eq!(
        delta
            .added_data_files()
            .iter()
            .map(DataFile::file_path)
            .collect::<Vec<_>>(),
        vec!["after.parquet"]
    );
    assert_eq!(
        actions.commit_plan().unwrap().canceled_created_paths,
        vec!["before.parquet".to_owned()]
    );
    let plan = actions.commit_plan().unwrap();
    assert!(matches!(
        plan.actions.as_slice(),
        [CommitAction::Data {
            truncate_base: true,
            ..
        }]
    ));
}

#[test]
fn commit_plan_preserves_data_only_epochs_without_truncate() {
    let mut actions = TestActionLog::default();
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("data.parquet")], Vec::new(), None)
            .unwrap(),
    );

    let plan = actions.commit_plan().unwrap();
    assert!(plan.truncate_guard.is_none());
    assert!(plan.canceled_created_paths.is_empty());
    assert!(matches!(
        plan.actions.as_slice(),
        [CommitAction::Data {
            truncate_base: false,
            ..
        }]
    ));
}

#[test]
fn commit_plan_replaces_pre_truncate_data_with_truncate_only() {
    let mut actions = TestActionLog::default();
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("discarded.parquet")], Vec::new(), None)
            .unwrap(),
    );
    actions.stage_truncate("metadata-v1.json".to_owned(), 0);

    let plan = actions.commit_plan().unwrap();
    assert_eq!(
        plan.truncate_guard.map(String::as_str),
        Some("metadata-v1.json")
    );
    assert_eq!(
        plan.canceled_created_paths,
        vec!["discarded.parquet".to_owned()]
    );
    assert!(matches!(
        plan.actions.as_slice(),
        [CommitAction::TruncateOnly]
    ));
}

#[test]
fn combined_delta_is_shared_until_the_action_log_changes() {
    let mut actions = TestActionLog::default();
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("first.parquet")], Vec::new(), None)
            .unwrap(),
    );

    let first = actions.combined_delta().unwrap().unwrap();
    let cached = actions.combined_delta().unwrap().unwrap();
    assert!(Arc::ptr_eq(&first, &cached));

    actions.stage_write(
        StagedWrite::new(0, vec![data_file("second.parquet")], Vec::new(), None)
            .unwrap(),
    );
    let rebuilt = actions.combined_delta().unwrap().unwrap();
    assert!(!Arc::ptr_eq(&first, &rebuilt));
    assert!(rebuilt.has_live_added_data_file_path("second.parquet"));
}

#[test]
fn populated_combined_delta_cache_is_invalidated_by_savepoint_rollback() {
    let mut actions = TestActionLog::default();
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("before.parquet")], Vec::new(), None)
            .unwrap(),
    );
    let marker = actions.mark();
    let before = actions.combined_delta().unwrap().unwrap();

    actions.stage_truncate("metadata-v1.json".to_owned(), 0);
    let truncated = actions.combined_delta().unwrap().unwrap();
    assert!(truncated.truncates_base());
    assert!(!Arc::ptr_eq(&before, &truncated));

    actions.rewind_to(marker);
    let restored = actions.combined_delta().unwrap().unwrap();
    assert!(!restored.truncates_base());
    assert!(restored.has_live_added_data_file_path("before.parquet"));
    assert!(!Arc::ptr_eq(&truncated, &restored));
}

#[test]
fn shared_action_log_snapshot_is_copy_on_write() {
    let mut current = Rc::new(TestActionLog::default());
    Rc::make_mut(&mut current).stage_write(
        StagedWrite::new(0, vec![data_file("before.parquet")], Vec::new(), None)
            .unwrap(),
    );
    let commit_snapshot = Rc::clone(&current);

    Rc::make_mut(&mut current).stage_write(
        StagedWrite::new(0, vec![data_file("after.parquet")], Vec::new(), None)
            .unwrap(),
    );

    let snapshotted_delta = commit_snapshot.combined_delta().unwrap().unwrap();
    assert!(snapshotted_delta.has_live_added_data_file_path("before.parquet"));
    assert!(!snapshotted_delta.has_live_added_data_file_path("after.parquet"));
    let current_delta = current.combined_delta().unwrap().unwrap();
    assert!(current_delta.has_live_added_data_file_path("after.parquet"));
}

#[test]
fn last_truncate_controls_baseline_and_canceled_regions() {
    let mut actions = TestActionLog::default();
    actions.stage_truncate("metadata-v1.json".to_owned(), 0);
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("middle.parquet")], Vec::new(), None)
            .unwrap(),
    );
    actions.stage_truncate("metadata-v2.json".to_owned(), 0);
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("after.parquet")], Vec::new(), None)
            .unwrap(),
    );

    let (index, truncate) = actions.last_truncate().unwrap();
    assert_eq!(index, 2);
    assert_eq!(truncate.guard, "metadata-v2.json");
    assert_eq!(
        actions.commit_plan().unwrap().canceled_created_paths,
        vec!["middle.parquet".to_owned()]
    );
}

#[test]
fn action_log_marker_rolls_back_truncate_and_later_data() {
    let mut actions = TestActionLog::default();
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("before.parquet")], Vec::new(), None)
            .unwrap(),
    );
    let marker = actions.mark();
    actions.stage_truncate("metadata-v1.json".to_owned(), 0);
    actions.stage_write(
        StagedWrite::new(0, vec![data_file("after.parquet")], Vec::new(), None)
            .unwrap(),
    );

    actions.rewind_to(marker);

    assert!(actions.last_truncate().is_none());
    let delta = actions.combined_delta().unwrap().unwrap();
    assert!(!delta.truncates_base());
    assert!(delta.has_live_added_data_file_path("before.parquet"));
    assert!(!delta.has_live_added_data_file_path("after.parquet"));
}

#[test]
fn drop_suppresses_commit_but_marker_can_restore_actions() {
    let mut actions = TestActionLog::default();
    actions.stage_truncate("metadata-v1.json".to_owned(), 0);
    let marker = actions.mark();
    actions.stage_drop();

    assert!(actions.is_dropped());
    assert!(actions.combined_delta().unwrap().is_none());

    actions.rewind_to(marker);
    assert!(!actions.is_dropped());
    assert!(actions.combined_delta().unwrap().unwrap().truncates_base());
}

#[test]
fn commit_plan_collects_canceled_files_without_truncate() {
    let dv1 = deletion_vector_file("dv1.puffin", "data-a.parquet", 4, 64);
    let dv2 = deletion_vector_file("dv2.puffin", "data-a.parquet", 4, 96);
    let mut actions = TestActionLog::default();
    actions.stage_write(
        StagedWrite::new(
            1,
            Vec::new(),
            vec![WrittenDeleteFile {
                delete_file: dv1.clone(),
                referenced_data_files: vec!["data-a.parquet".to_owned()],
                removed_delete_files: Vec::new(),
            }],
            None,
        )
        .unwrap(),
    );
    actions.stage_write(
        StagedWrite::new(
            2,
            Vec::new(),
            vec![WrittenDeleteFile {
                delete_file: dv2,
                referenced_data_files: vec!["data-a.parquet".to_owned()],
                removed_delete_files: vec![DeleteFileIdentity::from_data_file(&dv1)],
            }],
            None,
        )
        .unwrap(),
    );

    let plan = actions.commit_plan().unwrap();
    assert_eq!(plan.canceled_created_paths, vec!["dv1.puffin".to_owned()]);
}

#[test]
fn commit_plan_retains_shared_puffin_when_another_blob_survives_and_across_epochs() {
    let dv_a = deletion_vector_file("shared.puffin", "data-a.parquet", 4, 64);
    let dv_b = deletion_vector_file("shared.puffin", "data-b.parquet", 68, 64);
    let dv_a2 = deletion_vector_file("next.puffin", "data-a.parquet", 4, 80);
    let mut actions = TestActionLog::default();
    actions.stage_write(
        StagedWrite::new(
            1,
            Vec::new(),
            vec![
                WrittenDeleteFile {
                    delete_file: dv_a.clone(),
                    referenced_data_files: vec!["data-a.parquet".to_owned()],
                    removed_delete_files: Vec::new(),
                },
                WrittenDeleteFile {
                    delete_file: dv_b.clone(),
                    referenced_data_files: vec!["data-b.parquet".to_owned()],
                    removed_delete_files: Vec::new(),
                },
            ],
            None,
        )
        .unwrap(),
    );
    // Same epoch replaces only dv_a; dv_b still references shared.puffin.
    actions.stage_write(
        StagedWrite::new(
            2,
            Vec::new(),
            vec![WrittenDeleteFile {
                delete_file: dv_a2,
                referenced_data_files: vec!["data-a.parquet".to_owned()],
                removed_delete_files: vec![DeleteFileIdentity::from_data_file(&dv_a)],
            }],
            None,
        )
        .unwrap(),
    );
    assert!(
        actions
            .commit_plan()
            .unwrap()
            .canceled_created_paths
            .is_empty()
    );

    // Split into a second epoch via a metadata action, then supersede dv_b:
    // epoch 0 will still materialize intermediate snapshot S0 referencing
    // shared.puffin, so post-commit cleanup must not delete shared.puffin.
    actions.stage_properties(TablePropertyUpdate::new(
        FormatVersion::V3,
        HashMap::new(),
    ));
    let dv_b2 = deletion_vector_file("epoch2.puffin", "data-b.parquet", 4, 80);
    actions.stage_write(
        StagedWrite::new(
            3,
            Vec::new(),
            vec![WrittenDeleteFile {
                delete_file: dv_b2,
                referenced_data_files: vec!["data-b.parquet".to_owned()],
                removed_delete_files: vec![DeleteFileIdentity::from_data_file(&dv_b)],
            }],
            None,
        )
        .unwrap(),
    );
    assert!(
        actions
            .commit_plan()
            .unwrap()
            .canceled_created_paths
            .is_empty()
    );
}

fn deletion_vector_file(
    path: &str,
    referenced_data_file: &str,
    offset: i64,
    size: i64,
) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(path.to_owned())
        .file_format(DataFileFormat::Puffin)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(1)
        .file_size_in_bytes(100)
        .referenced_data_file(Some(referenced_data_file.to_owned()))
        .content_offset(Some(offset))
        .content_size_in_bytes(Some(size))
        .build()
        .unwrap()
}

fn data_file(path: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_owned())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(1)
        .file_size_in_bytes(100)
        .build()
        .unwrap()
}
