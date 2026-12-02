use super::*;
use crate::engine::compactor::CompactionRunStats;

#[derive(Default)]
pub(super) struct StorageObservabilityCounters {
    pub(super) wal: WalObservabilityCounters,
    pub(super) retention: RetentionObservabilityCounters,
    pub(super) flush: FlushObservabilityCounters,
    pub(super) compaction: CompactionObservabilityCounters,
    pub(super) query: QueryObservabilityCounters,
    pub(super) rollup: RollupObservabilityCounters,
    pub(super) remote: RemoteStorageObservabilityState,
    pub(super) health: HealthObservabilityState,
}

impl StorageObservabilityCounters {
    pub(super) fn record_admission_backpressure_delay(&self, duration: Duration) {
        self.flush
            .admission_backpressure_delays_total
            .fetch_add(1, Ordering::Relaxed);
        self.flush
            .admission_backpressure_delay_nanos_total
            .fetch_add(
                duration.as_nanos().min(u64::MAX as u128) as u64,
                Ordering::Relaxed,
            );
    }

    pub(super) fn record_admission_pressure_relief_request(&self) {
        self.flush
            .admission_pressure_relief_requests_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_admission_pressure_relief_observed(&self) {
        self.flush
            .admission_pressure_relief_observed_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_admission_memory_rejection(
        &self,
        estimate_bytes: usize,
        budget_bytes: usize,
        required_bytes: usize,
    ) {
        self.flush
            .admission_memory_rejections_total
            .fetch_add(1, Ordering::Relaxed);
        self.flush
            .admission_memory_last_estimate_bytes
            .store(saturating_u64_from_usize(estimate_bytes), Ordering::Relaxed);
        self.flush.admission_memory_last_shortfall_bytes.store(
            saturating_u64_from_usize(required_bytes.saturating_sub(budget_bytes)),
            Ordering::Relaxed,
        );
    }

    pub(super) fn record_compaction_result(&self, stats: CompactionRunStats, duration_nanos: u64) {
        self.compaction.runs_total.fetch_add(1, Ordering::Relaxed);
        self.compaction
            .duration_nanos_total
            .fetch_add(duration_nanos, Ordering::Relaxed);
        self.compaction.source_segments_total.fetch_add(
            saturating_u64_from_usize(stats.source_segments),
            Ordering::Relaxed,
        );
        self.compaction.output_segments_total.fetch_add(
            saturating_u64_from_usize(stats.output_segments),
            Ordering::Relaxed,
        );
        self.compaction.source_chunks_total.fetch_add(
            saturating_u64_from_usize(stats.source_chunks),
            Ordering::Relaxed,
        );
        self.compaction.output_chunks_total.fetch_add(
            saturating_u64_from_usize(stats.output_chunks),
            Ordering::Relaxed,
        );
        self.compaction.source_points_total.fetch_add(
            saturating_u64_from_usize(stats.source_points),
            Ordering::Relaxed,
        );
        self.compaction.output_points_total.fetch_add(
            saturating_u64_from_usize(stats.output_points),
            Ordering::Relaxed,
        );
        self.compaction.passthrough_chunks_total.fetch_add(
            saturating_u64_from_usize(stats.passthrough_chunks),
            Ordering::Relaxed,
        );
        self.compaction.passthrough_points_total.fetch_add(
            saturating_u64_from_usize(stats.passthrough_points),
            Ordering::Relaxed,
        );
        if stats.compacted {
            self.compaction
                .success_total
                .fetch_add(1, Ordering::Relaxed);
            if stats.source_level == Some(2) && stats.target_level == Some(2) {
                self.compaction
                    .l2_to_l2_runs_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        } else {
            self.compaction.noop_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// C-17：记录一次 close 压实到达拍数上限仍未收敛。
    pub(super) fn record_close_compaction_pass_limit_hit(&self) {
        self.compaction
            .close_pass_limit_hits_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_compaction_error(&self, duration_nanos: u64) {
        self.compaction.runs_total.fetch_add(1, Ordering::Relaxed);
        self.compaction.errors_total.fetch_add(1, Ordering::Relaxed);
        self.compaction
            .duration_nanos_total
            .fetch_add(duration_nanos, Ordering::Relaxed);
    }

    pub(super) fn record_background_worker_error(
        &self,
        worker: &'static str,
        error: &TsinkError,
        fail_fast_enabled: bool,
    ) {
        self.health
            .background_errors_total
            .fetch_add(1, Ordering::Relaxed);
        *self.health.last_background_error.write() =
            Some(format!("{worker} worker error: {error}"));
        if fail_fast_enabled {
            self.health
                .fail_fast_triggered
                .store(true, Ordering::SeqCst);
        }
    }

    pub(super) fn record_maintenance_error(&self, operation: &'static str, error: &TsinkError) {
        self.health
            .maintenance_errors_total
            .fetch_add(1, Ordering::Relaxed);
        *self.health.last_maintenance_error.write() = Some(format!("{operation}: {error}"));
    }

    pub(super) fn record_remote_catalog_refresh_success(&self, refreshed_at_unix_ms: u64) {
        self.remote
            .catalog_refreshes_total
            .fetch_add(1, Ordering::Relaxed);
        self.remote.accessible.store(true, Ordering::Relaxed);
        self.remote
            .last_successful_refresh_unix_ms
            .store(refreshed_at_unix_ms, Ordering::Relaxed);
        self.remote
            .last_refresh_attempt_unix_ms
            .store(refreshed_at_unix_ms, Ordering::Relaxed);
        self.remote
            .consecutive_refresh_failures
            .store(0, Ordering::Relaxed);
        self.remote
            .next_refresh_retry_unix_ms
            .store(0, Ordering::Relaxed);
        *self.remote.last_refresh_error.write() = None;
    }

    pub(super) fn record_remote_catalog_refresh_error(
        &self,
        operation: &'static str,
        error: &TsinkError,
        attempted_at_unix_ms: u64,
        next_retry_unix_ms: u64,
        consecutive_failures: u32,
    ) {
        self.remote
            .catalog_refresh_errors_total
            .fetch_add(1, Ordering::Relaxed);
        self.remote.accessible.store(false, Ordering::Relaxed);
        self.remote
            .last_refresh_attempt_unix_ms
            .store(attempted_at_unix_ms, Ordering::Relaxed);
        self.remote
            .next_refresh_retry_unix_ms
            .store(next_retry_unix_ms, Ordering::Relaxed);
        self.remote
            .consecutive_refresh_failures
            .store(u64::from(consecutive_failures), Ordering::Relaxed);
        *self.remote.last_refresh_error.write() = Some(format!("{operation}: {error}"));
    }
}

#[derive(Default)]
pub(super) struct WalObservabilityCounters {
    pub(super) replay_runs_total: AtomicU64,
    pub(super) replay_frames_total: AtomicU64,
    pub(super) replay_series_definitions_total: AtomicU64,
    pub(super) replay_sample_batches_total: AtomicU64,
    pub(super) replay_points_total: AtomicU64,
    pub(super) replay_errors_total: AtomicU64,
    pub(super) replay_duration_nanos_total: AtomicU64,
    pub(super) append_series_definitions_total: AtomicU64,
    pub(super) append_sample_batches_total: AtomicU64,
    pub(super) append_points_total: AtomicU64,
    pub(super) append_bytes_total: AtomicU64,
    pub(super) append_errors_total: AtomicU64,
    pub(super) resets_total: AtomicU64,
    pub(super) reset_errors_total: AtomicU64,
    pub(super) prefix_reclaims_total: AtomicU64,
    pub(super) prefix_reclaimed_bytes_total: AtomicU64,
    pub(super) prefix_reclaim_errors_total: AtomicU64,
}

pub(super) struct RetentionObservabilityCounters {
    pub(super) future_skew_points_total: AtomicU64,
    pub(super) future_skew_max_timestamp: AtomicI64,
}

impl Default for RetentionObservabilityCounters {
    fn default() -> Self {
        Self {
            future_skew_points_total: AtomicU64::new(0),
            future_skew_max_timestamp: AtomicI64::new(i64::MIN),
        }
    }
}

#[derive(Default)]
pub(super) struct FlushObservabilityCounters {
    pub(super) pipeline_runs_total: AtomicU64,
    pub(super) pipeline_success_total: AtomicU64,
    pub(super) pipeline_timeout_total: AtomicU64,
    pub(super) pipeline_errors_total: AtomicU64,
    pub(super) pipeline_duration_nanos_total: AtomicU64,
    pub(super) admission_backpressure_delays_total: AtomicU64,
    pub(super) admission_backpressure_delay_nanos_total: AtomicU64,
    pub(super) admission_pressure_relief_requests_total: AtomicU64,
    pub(super) admission_pressure_relief_observed_total: AtomicU64,
    pub(super) admission_memory_rejections_total: AtomicU64,
    pub(super) admission_memory_last_estimate_bytes: AtomicU64,
    pub(super) admission_memory_last_shortfall_bytes: AtomicU64,
    pub(super) active_flush_runs_total: AtomicU64,
    pub(super) active_flush_errors_total: AtomicU64,
    pub(super) active_flushed_series_total: AtomicU64,
    pub(super) active_flushed_chunks_total: AtomicU64,
    pub(super) active_flushed_points_total: AtomicU64,
    pub(super) persist_runs_total: AtomicU64,
    pub(super) persist_success_total: AtomicU64,
    pub(super) persist_noop_total: AtomicU64,
    pub(super) persist_errors_total: AtomicU64,
    pub(super) replaced_published_roots_total: AtomicU64,
    pub(super) persisted_series_total: AtomicU64,
    pub(super) persisted_chunks_total: AtomicU64,
    pub(super) persisted_points_total: AtomicU64,
    pub(super) persisted_segments_total: AtomicU64,
    pub(super) persist_duration_nanos_total: AtomicU64,
    /// Full O(series) reconciliation passes executed by the rate-limited
    /// flush anchor (S6); persists between anchors rely on incremental
    /// accounting only.
    pub(super) memory_reconciles_total: AtomicU64,
    pub(super) evicted_sealed_chunks_total: AtomicU64,
    /// P1 seal 门控：当前 head 因达到最小点数 / 年龄到期 / 未落盘 WAL 上限而 seal 的次数。
    pub(super) seal_trigger_points_total: AtomicU64,
    pub(super) seal_trigger_age_total: AtomicU64,
    pub(super) seal_trigger_wal_total: AtomicU64,
    /// P1 seal 门控：bounded 拍因未达门槛而保持 head 打开的（series × 拍）计数。
    pub(super) seal_hold_total: AtomicU64,
    /// P1 catalog 持久化：进入持久化路径的次数 / 实际写盘次数 / 被节流或内容未变跳过次数。
    /// 稳态应满足 attempts ≈ skipped、persisted 只在锚点或跨窗口变更时增长。
    pub(super) catalog_persist_attempts_total: AtomicU64,
    pub(super) catalog_persisted_total: AtomicU64,
    pub(super) catalog_persist_skipped_total: AtomicU64,
    /// W3-T4 catalog 增量持久化：delta 追加笔数 / 累计 delta 字节 / 全量
    /// checkpoint 写入次数。启动重放三项（replayed / apply_fallback /
    /// fingerprint_fallback）发生在实例构造之前，由 StartupFinalizePhase 播种。
    pub(super) catalog_delta_appended_total: AtomicU64,
    pub(super) catalog_delta_bytes_total: AtomicU64,
    pub(super) catalog_checkpoint_total: AtomicU64,
    pub(super) catalog_delta_replayed_total: AtomicU64,
    pub(super) catalog_delta_apply_fallback_total: AtomicU64,
    pub(super) catalog_delta_fingerprint_fallback_total: AtomicU64,
    /// W4-T0：被驱逐槽位重映射撞上已删除源段路径的次数（含 resolver 未能
    /// 提供替代路径的情形；计数在 resolver 调用之前，装载报 `NotFound` 即计
    /// 一次，随后才尝试「按当前持久化索引重解析 + 重试一次」）。
    pub(super) persisted_remap_not_found_total: AtomicU64,
    pub(super) tier_moves_total: AtomicU64,
    pub(super) tier_move_errors_total: AtomicU64,
    pub(super) expired_segments_total: AtomicU64,
    pub(super) hot_segments_visible: AtomicU64,
    pub(super) warm_segments_visible: AtomicU64,
    pub(super) cold_segments_visible: AtomicU64,
}

#[derive(Default)]
pub(super) struct CompactionObservabilityCounters {
    pub(super) runs_total: AtomicU64,
    pub(super) success_total: AtomicU64,
    pub(super) noop_total: AtomicU64,
    pub(super) errors_total: AtomicU64,
    pub(super) source_segments_total: AtomicU64,
    pub(super) output_segments_total: AtomicU64,
    pub(super) source_chunks_total: AtomicU64,
    pub(super) output_chunks_total: AtomicU64,
    pub(super) source_points_total: AtomicU64,
    pub(super) output_points_total: AtomicU64,
    pub(super) passthrough_chunks_total: AtomicU64,
    pub(super) passthrough_points_total: AtomicU64,
    pub(super) duration_nanos_total: AtomicU64,
    /// W4-T4: completed L2→L2 terminal-convergence passes (source_level ==
    /// target_level == 2, compacted). The convergence backlog drains across
    /// background ticks, so this grows gradually on instances with a legacy
    /// L2 segment surplus.
    pub(super) l2_to_l2_runs_total: AtomicU64,
    /// C-17：close 压实跑满拍数上限仍未收敛的次数。大于 0 表示关闭时仍有
    /// 压实残余，已留给下次 open/后台拍继续处理（不是数据丢失）。
    pub(super) close_pass_limit_hits_total: AtomicU64,
}

#[derive(Default)]
pub(super) struct QueryObservabilityCounters {
    pub(super) select_calls_total: AtomicU64,
    pub(super) select_errors_total: AtomicU64,
    pub(super) select_duration_nanos_total: AtomicU64,
    pub(super) select_points_returned_total: AtomicU64,
    pub(super) select_with_options_calls_total: AtomicU64,
    pub(super) select_with_options_errors_total: AtomicU64,
    pub(super) select_with_options_duration_nanos_total: AtomicU64,
    pub(super) select_with_options_points_returned_total: AtomicU64,
    pub(super) select_all_calls_total: AtomicU64,
    pub(super) select_all_errors_total: AtomicU64,
    pub(super) select_all_duration_nanos_total: AtomicU64,
    pub(super) select_all_series_returned_total: AtomicU64,
    pub(super) select_all_points_returned_total: AtomicU64,
    pub(super) select_series_calls_total: AtomicU64,
    pub(super) select_series_errors_total: AtomicU64,
    pub(super) select_series_duration_nanos_total: AtomicU64,
    pub(super) select_series_returned_total: AtomicU64,
    pub(super) merge_path_queries_total: AtomicU64,
    pub(super) merge_path_shard_snapshots_total: AtomicU64,
    pub(super) merge_path_shard_snapshot_wait_nanos_total: AtomicU64,
    pub(super) merge_path_shard_snapshot_hold_nanos_total: AtomicU64,
    pub(super) append_sort_path_queries_total: AtomicU64,
    pub(super) hot_only_query_plans_total: AtomicU64,
    pub(super) warm_tier_query_plans_total: AtomicU64,
    pub(super) cold_tier_query_plans_total: AtomicU64,
    pub(super) hot_tier_persisted_chunks_read_total: AtomicU64,
    pub(super) warm_tier_persisted_chunks_read_total: AtomicU64,
    pub(super) cold_tier_persisted_chunks_read_total: AtomicU64,
    pub(super) warm_tier_fetch_duration_nanos_total: AtomicU64,
    pub(super) cold_tier_fetch_duration_nanos_total: AtomicU64,
    pub(super) rollup_query_plans_total: AtomicU64,
    pub(super) partial_rollup_query_plans_total: AtomicU64,
    pub(super) rollup_points_read_total: AtomicU64,
}

#[derive(Default)]
pub(super) struct RollupObservabilityCounters {
    pub(super) worker_runs_total: AtomicU64,
    pub(super) worker_success_total: AtomicU64,
    pub(super) worker_errors_total: AtomicU64,
    pub(super) policy_runs_total: AtomicU64,
    pub(super) buckets_materialized_total: AtomicU64,
    pub(super) points_materialized_total: AtomicU64,
    pub(super) last_run_duration_nanos: AtomicU64,
}

pub(super) struct RemoteStorageObservabilityState {
    pub(super) catalog_refreshes_total: AtomicU64,
    pub(super) catalog_refresh_errors_total: AtomicU64,
    pub(super) accessible: AtomicBool,
    pub(super) last_refresh_attempt_unix_ms: AtomicU64,
    pub(super) last_successful_refresh_unix_ms: AtomicU64,
    pub(super) consecutive_refresh_failures: AtomicU64,
    pub(super) next_refresh_retry_unix_ms: AtomicU64,
    pub(super) last_refresh_error: RwLock<Option<String>>,
}

impl RemoteStorageObservabilityState {
    pub(super) fn accessible_or_default(&self, enabled: bool) -> bool {
        if enabled {
            self.accessible.load(Ordering::Relaxed)
        } else {
            true
        }
    }
}

impl Default for RemoteStorageObservabilityState {
    fn default() -> Self {
        Self {
            catalog_refreshes_total: AtomicU64::new(0),
            catalog_refresh_errors_total: AtomicU64::new(0),
            accessible: AtomicBool::new(true),
            last_refresh_attempt_unix_ms: AtomicU64::new(0),
            last_successful_refresh_unix_ms: AtomicU64::new(0),
            consecutive_refresh_failures: AtomicU64::new(0),
            next_refresh_retry_unix_ms: AtomicU64::new(0),
            last_refresh_error: RwLock::new(None),
        }
    }
}

#[derive(Default)]
pub(super) struct HealthObservabilityState {
    pub(super) background_errors_total: AtomicU64,
    pub(super) maintenance_errors_total: AtomicU64,
    pub(super) fail_fast_triggered: AtomicBool,
    pub(super) last_background_error: RwLock<Option<String>>,
    pub(super) last_maintenance_error: RwLock<Option<String>>,
}
