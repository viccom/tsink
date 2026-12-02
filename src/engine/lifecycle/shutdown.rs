use super::*;
use parking_lot::{Mutex, MutexGuard};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

/// C-17：close 压实未收敛的跨会话标记。close 跑到拍数上限仍有产出时写入，
/// 下次 open 读取并告警后删除。它只是诊断信号，不参与恢复正确性。
const CLOSE_COMPACTION_UNSETTLED_MARKER: &str = ".close-compaction-unsettled";

fn close_compaction_marker_path(series_index_path: Option<&Path>) -> Option<PathBuf> {
    series_index_path
        .and_then(Path::parent)
        .map(|base| base.join(CLOSE_COMPACTION_UNSETTLED_MARKER))
}

fn write_close_compaction_unsettled_marker(
    path: &Path,
    passes: usize,
    pass_limit: usize,
) -> std::io::Result<()> {
    // Diagnostic marker only: a short single write is acceptable here. A
    // partially written marker still signals "previous close did not settle";
    // the reader treats unparsable content as such.
    std::fs::write(path, format!("passes={passes}\npass_limit={pass_limit}\n"))
}

fn take_close_compaction_unsettled_marker(path: &Path) -> std::io::Result<Option<String>> {
    match std::fs::read_to_string(path) {
        Ok(body) => {
            // Best-effort removal: a stale marker only repeats the warning on
            // the next open, it never blocks startup.
            let _ = std::fs::remove_file(path);
            Ok(Some(body))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

#[derive(Clone, Copy)]
struct LifecycleShutdownContext<'a> {
    background_maintenance_lock: &'a Mutex<()>,
    compaction_lock: &'a Mutex<()>,
    write_limiter: &'a crate::concurrency::Semaphore,
    write_timeout: std::time::Duration,
    numeric_compactor: Option<&'a Compactor>,
    blob_compactor: Option<&'a Compactor>,
    pending_persisted_segment_diff: &'a Mutex<PendingPersistedSegmentDiff>,
    persisted_index_dirty: &'a AtomicBool,
    observability: &'a StorageObservabilityCounters,
    series_index_path: Option<&'a Path>,
}

impl<'a> LifecycleShutdownContext<'a> {
    fn background_maintenance_gate(self) -> MutexGuard<'a, ()> {
        self.background_maintenance_lock.lock()
    }

    fn compaction_gate(self) -> MutexGuard<'a, ()> {
        self.compaction_lock.lock()
    }

    fn acquire_close_write_permits(self) -> Result<Vec<crate::concurrency::SemaphoreGuard<'a>>> {
        self.write_limiter.acquire_all(self.write_timeout)
    }

    fn compact_until_settled(self, max_passes: usize) -> Result<usize> {
        let _compaction_guard = self.compaction_gate();
        let pass_limit = max_passes.max(1);
        let mut passes = 0usize;
        let mut settled = false;
        for _ in 0..pass_limit {
            let changes = ChunkStorage::compact_compactors_for_close_with_changes(
                self.numeric_compactor,
                self.blob_compactor,
                Some(self.observability),
            )?;
            if changes.is_empty() {
                settled = true;
                break;
            }
            self.pending_persisted_segment_diff.lock().merge(changes);
            self.persisted_index_dirty.store(true, Ordering::SeqCst);
            passes = passes.saturating_add(1);
        }
        // C-17（edge-hardening 复核）：达到拍数上限但仍有压实产出时，不能
        // 静默当作“已收敛”。这里只告警并保留残余工作给下一次启动/后台拍，
        // 不延长关闭时间（关闭路径的时长仍受上限约束）。
        if !settled && passes >= pass_limit {
            self.observability.record_close_compaction_pass_limit_hit();
            tracing::warn!(
                passes,
                pass_limit,
                "close compaction hit its pass limit; remaining compaction backlog will be resumed on next open/background tick"
            );
            if let Some(path) = close_compaction_marker_path(self.series_index_path) {
                if let Err(err) = write_close_compaction_unsettled_marker(&path, passes, pass_limit)
                {
                    tracing::warn!(
                        path = %path.display(),
                        error = %err,
                        "failed to persist close compaction unsettled marker"
                    );
                }
            }
        }
        Ok(passes)
    }

    fn persisted_index_dirty(self) -> bool {
        self.persisted_index_dirty.load(Ordering::SeqCst)
    }

    fn record_deferred_dirty_refresh(self, err: &TsinkError) {
        self.observability
            .record_maintenance_error("close dirty persisted refresh", err);
    }
}

/// Per-pass outcome of a budgeted compaction drain over all compactors.
#[derive(Debug, Default)]
pub(in crate::engine::storage_engine) struct CompactionDrainPass {
    pub(in crate::engine::storage_engine) changes: PendingPersistedSegmentDiff,
    pub(in crate::engine::storage_engine) compaction_runs: usize,
    pub(in crate::engine::storage_engine) l0_to_l1_runs: usize,
    pub(in crate::engine::storage_engine) l1_to_l2_runs: usize,
    /// Terminal-level convergence passes taken within this drain. L2→L2
    /// never keeps the drain running (see `drain_compactors_with_budget`),
    /// so per lane this is at most 1 per drain call.
    pub(in crate::engine::storage_engine) l2_to_l2_runs: usize,
    pub(in crate::engine::storage_engine) backlog_remains: bool,
}

impl ChunkStorage {
    fn lifecycle_shutdown_context(&self) -> LifecycleShutdownContext<'_> {
        LifecycleShutdownContext {
            background_maintenance_lock: &self.coordination.background_maintenance_lock,
            compaction_lock: self.coordination.compaction_lock.as_ref(),
            write_limiter: &self.runtime.write_limiter,
            write_timeout: self.runtime.write_timeout,
            numeric_compactor: self.persisted.numeric_compactor.as_ref(),
            blob_compactor: self.persisted.blob_compactor.as_ref(),
            pending_persisted_segment_diff: &self.persisted.pending_persisted_segment_diff,
            persisted_index_dirty: self.persisted.persisted_index_dirty.as_ref(),
            observability: self.observability.as_ref(),
            series_index_path: self.persisted.series_index_path.as_deref(),
        }
    }

    /// C-17：上次 close 是否因压实拍数上限未收敛。open/finalize 阶段调用一次：
    /// 读取标记并告警，然后删除。仅诊断，不影响恢复流程。
    pub(in crate::engine) fn report_close_compaction_unsettled(&self) {
        let Some(path) = close_compaction_marker_path(self.persisted.series_index_path.as_deref())
        else {
            return;
        };
        match take_close_compaction_unsettled_marker(&path) {
            Ok(Some(body)) => {
                let detail = body.lines().take(4).collect::<Vec<_>>().join(", ");
                tracing::warn!(
                    marker = %path.display(),
                    detail = %detail,
                    "previous close compaction did not settle before shutdown; backlog is resumed on this open/background tick"
                );
            }
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    marker = %path.display(),
                    error = %err,
                    "failed to read previous close compaction unsettled marker"
                );
            }
        }
    }

    /// Drains eligible compaction work: keeps taking window passes through
    /// [`Compactor::compact_once_with_changes`] until a pass reports no work
    /// (settled) or the lane's share of the pass time budget is spent. Each
    /// iteration re-enters the level round-robin arbitration, so a sustained
    /// L0 backlog cannot starve L1->L2 inside the drain. The budget gates
    /// *starting* the next pass, so one drain always performs at least one
    /// compaction attempt and may overshoot the budget by a single pass; the
    /// background worker holds the compaction gate for at most
    /// `budget + one pass`, bounding how long close/manual compaction waits.
    /// Each lane gets its own full budget so a permanently backlogged numeric
    /// lane cannot starve the blob lane out of its turns.
    ///
    /// L2→L2 terminal convergence is different: a pass that took one is
    /// counted (`l2_to_l2_runs`) and then ends the lane's loop without
    /// setting `backlog_remains`. Terminal convergence is background progress
    /// work spread over the compaction ticks (a 15.8k-segment legacy backlog
    /// needs ~1000 window passes; draining it inside one call would hold the
    /// compaction gate for the whole time budget and starve close/manual
    /// compaction), so one drain call takes at most one convergence window
    /// per lane and reports settled.
    pub(in crate::engine::storage_engine) fn drain_compactors_with_budget(
        numeric_compactor: Option<&Compactor>,
        blob_compactor: Option<&Compactor>,
        observability: Option<&StorageObservabilityCounters>,
        time_budget: std::time::Duration,
    ) -> Result<CompactionDrainPass> {
        let mut pass = CompactionDrainPass::default();
        for compactor in [numeric_compactor, blob_compactor].into_iter().flatten() {
            let deadline = Instant::now() + time_budget;
            loop {
                let (changes, stats) = Self::run_compactor_pass_once(compactor, observability)?;
                pass.changes.merge(changes);
                if !stats.compacted {
                    break;
                }
                pass.compaction_runs += 1;
                match (stats.source_level, stats.target_level) {
                    (Some(0), Some(1)) => pass.l0_to_l1_runs += 1,
                    (Some(1), Some(2)) => pass.l1_to_l2_runs += 1,
                    (Some(2), Some(2)) => {
                        // Terminal convergence: never keeps the drain
                        // running and never flags a backlog — the next
                        // compaction tick picks up the next window.
                        pass.l2_to_l2_runs += 1;
                        break;
                    }
                    _ => {}
                }
                if Instant::now() >= deadline {
                    // Eligible work was still being found when the budget ran
                    // out; flag it so the worker expedites the next pass.
                    pass.backlog_remains = true;
                    break;
                }
            }
        }
        Ok(pass)
    }

    /// Close-drain compaction: one pass per compactor, deferring terminal
    /// (L2→L2) convergence to the background worker so a legacy L2 backlog
    /// cannot extend graceful shutdown.
    pub(in super::super) fn compact_compactors_for_close_with_changes(
        numeric_compactor: Option<&Compactor>,
        blob_compactor: Option<&Compactor>,
        observability: Option<&StorageObservabilityCounters>,
    ) -> Result<PendingPersistedSegmentDiff> {
        let mut changes = PendingPersistedSegmentDiff::default();
        if let Some(compactor) = numeric_compactor {
            changes.merge(Self::run_close_compactor_once(compactor, observability)?);
        }
        if let Some(compactor) = blob_compactor {
            changes.merge(Self::run_close_compactor_once(compactor, observability)?);
        }
        Ok(changes)
    }

    fn run_close_compactor_once(
        compactor: &Compactor,
        observability: Option<&StorageObservabilityCounters>,
    ) -> Result<PendingPersistedSegmentDiff> {
        let started = Instant::now();
        match compactor.compact_once_for_close() {
            Ok(outcome) => {
                let stats = outcome.stats;
                if let Some(obs) = observability {
                    obs.record_compaction_result(stats, elapsed_nanos_u64(started));
                }
                let mut changes = PendingPersistedSegmentDiff::default();
                if stats.compacted {
                    changes.record_changes(outcome.output_roots, outcome.source_roots);
                }
                Ok(changes)
            }
            Err(err) => {
                if let Some(obs) = observability {
                    obs.record_compaction_error(elapsed_nanos_u64(started));
                }
                Err(err)
            }
        }
    }

    fn run_compactor_pass_once(
        compactor: &Compactor,
        observability: Option<&StorageObservabilityCounters>,
    ) -> Result<(
        PendingPersistedSegmentDiff,
        crate::engine::compactor::CompactionRunStats,
    )> {
        let started = Instant::now();
        match compactor.compact_once_with_changes() {
            Ok(outcome) => {
                let stats = outcome.stats;
                if let Some(obs) = observability {
                    obs.record_compaction_result(stats, elapsed_nanos_u64(started));
                }
                let mut changes = PendingPersistedSegmentDiff::default();
                if stats.compacted {
                    changes.record_changes(outcome.output_roots, outcome.source_roots);
                }
                Ok((changes, stats))
            }
            Err(err) => {
                if let Some(obs) = observability {
                    obs.record_compaction_error(elapsed_nanos_u64(started));
                }
                Err(err)
            }
        }
    }

    fn close_should_defer_dirty_refresh_error(err: &TsinkError) -> bool {
        crate::engine::segment::segment_validation_error_message(err).is_some()
            || matches!(err, TsinkError::Other(message) if message.contains("during runtime refresh"))
    }

    fn execute_close_pipeline(&self) -> Result<()> {
        let shutdown = self.lifecycle_shutdown_context();
        let _background_maintenance_guard = shutdown.background_maintenance_gate();
        let mut deferred_dirty_refresh = false;
        let _write_permits = shutdown.acquire_close_write_permits()?;
        self.flush_all_active()?;
        self.persist_segment()?;
        self.sweep_expired_persisted_segments()?;
        if self.memory_budget_value() != usize::MAX {
            self.refresh_memory_usage();
        }
        shutdown.compact_until_settled(CLOSE_COMPACTION_MAX_PASSES)?;
        if shutdown.persisted_index_dirty() || self.has_known_persisted_segment_changes() {
            if let Err(err) = self.refresh_dirty_persisted_segments_claimed() {
                if Self::close_should_defer_dirty_refresh_error(&err) {
                    shutdown.record_deferred_dirty_refresh(&err);
                    tracing::warn!(
                        error = %err,
                        "Close deferred dirty persisted refresh and kept the last visible catalog"
                    );
                    deferred_dirty_refresh = true;
                } else {
                    return Err(err);
                }
            }
        }
        self.persist_tombstones_index()?;
        if deferred_dirty_refresh {
            self.checkpoint_series_registry_index_allow_invalid_catalog()
        } else {
            self.checkpoint_series_registry_index()
        }
    }

    pub(in super::super) fn close_impl(&self) -> Result<()> {
        self.start_close_transition()?;
        let close_result = self.execute_close_pipeline();
        self.finish_close_transition(close_result)
    }
}

#[cfg(test)]
mod close_unsettled_marker_tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn marker_roundtrip_reports_content_and_removes_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join(CLOSE_COMPACTION_UNSETTLED_MARKER);

        write_close_compaction_unsettled_marker(&path, 128, 128).unwrap();
        assert!(path.exists());

        let body = take_close_compaction_unsettled_marker(&path).unwrap();
        assert_eq!(body.as_deref(), Some("passes=128\npass_limit=128\n"));
        assert!(!path.exists(), "marker must be consumed on open");

        assert!(take_close_compaction_unsettled_marker(&path)
            .unwrap()
            .is_none());
    }

    #[test]
    fn marker_path_is_derived_from_series_index_parent() {
        let base = Path::new("/data/tsink/series_index.bin");
        assert_eq!(
            close_compaction_marker_path(Some(base)),
            Some(PathBuf::from("/data/tsink/.close-compaction-unsettled"))
        );
        assert_eq!(close_compaction_marker_path(None), None);
    }
}
