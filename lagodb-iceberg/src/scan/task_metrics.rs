//! Physical task inventory facts shared by PostgreSQL and query-offload scans.

use std::collections::HashSet;

use iceberg_lite::scan::FileScanTask;
use lagodb_core::runtime_api::TableScanTaskMetrics;

pub(crate) trait IcebergTaskMetrics {
    fn task_metrics(&self, total_data_files: Option<u64>) -> TableScanTaskMetrics;
}

impl IcebergTaskMetrics for [FileScanTask] {
    fn task_metrics(&self, total_data_files: Option<u64>) -> TableScanTaskMetrics {
        let mut unique_files = HashSet::with_capacity(self.len());
        let mut planned_bytes = 0_u64;
        for task in self {
            unique_files.insert(task.data_file_path());
            planned_bytes = planned_bytes.saturating_add(task.length);
        }
        let planned_files = unique_files.len() as u64;
        let pruned_files =
            total_data_files.and_then(|total| total.checked_sub(planned_files));
        TableScanTaskMetrics::new(self.len() as u64, planned_files, planned_bytes)
            .with_pruned_files(pruned_files)
    }
}
