use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::fs;
use std::path::Component;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::engine::chunk::{Chunk, ChunkHeader, ChunkPoint, ValueLane};
use crate::engine::durability::WalHighWatermark;
use crate::engine::encoder::Encoder;
use crate::engine::fs_utils::{remove_dir_if_exists, write_file_atomically_and_sync_parent};
use crate::engine::segment::{
    count_level_segment_dirs, is_not_found_error, list_segment_dirs, load_segment_for_compaction,
    load_segments_runtime_strict, read_segment_manifest, segment_validation_error, LoadedSegment,
    PersistedSeries, SegmentManifest, SegmentValidationContext, SegmentWriter,
};
use crate::engine::series::{SeriesId, SeriesRegistry};
use crate::engine::tombstone::{
    load_tombstones, timestamp_is_tombstoned, TombstoneMap, TombstoneRange, TOMBSTONES_FILE_NAME,
};
use crate::{Result, TsinkError};
use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};

#[path = "compactor/execution.rs"]
mod execution;
#[path = "compactor/planning.rs"]
mod planning;

pub(in crate::engine) use self::execution::finalize_pending_compaction_replacements;

const DEFAULT_L0_TRIGGER: usize = 4;
const DEFAULT_L1_TRIGGER: usize = 4;
/// L2 terminal-level convergence trigger: the L2 total segment count above
/// which same-level convergence passes may run (0 disables convergence
/// entirely, keeping the pre-W4-T4 terminal behavior). Default exposure:
/// [`StorageBuilder::with_l2_compaction_trigger`](crate::storage::StorageBuilder::with_l2_compaction_trigger).
pub(crate) const DEFAULT_L2_TRIGGER: usize = 32;
/// Source window: how many same-level segments one compaction pass may merge.
/// Raised from 8 to 16 so a single pass amortizes the per-pass fixed costs
/// (marker directory scan, tombstone parse, full-level survey, drain-budget
/// yield park) over twice the input. Paired with the 8M-point output budget,
/// a full window of 16x1M-point L0 shards re-emits as 2x8M L1 segments
/// instead of leaving half the backlog for the next pass.
///
/// Exposure: [`StorageBuilder::with_source_window_segments`](crate::storage::StorageBuilder::with_source_window_segments)
/// overrides this per deployment; this constant stays the default.
pub(crate) const DEFAULT_SOURCE_WINDOW_SEGMENTS: usize = 16;
/// Point budget for one compaction output segment, independent of the chunk
/// point cap. It used to be `chunk_point_cap * 512`, which silently shrank the
/// budget (and multiplied the output segment / file count by the same factor)
/// whenever chunk_points was tuned below its 2048 default (rs-iot runs
/// chunk_points=512 and got a 4x segment amplification). It is now 8x the L0
/// flush shard size (1M points): a budget equal to the shard size made an
/// L0->L1 merge of 8x1M re-emit ~8x1M ("8-in-8-out"), so the level segment
/// count never shrank. 8 x 1,048,576 = 8,388,608 points.
///
/// Exposure: [`StorageBuilder::with_output_segment_point_budget`](crate::storage::StorageBuilder::with_output_segment_point_budget)
/// overrides this per deployment; this constant stays the default.
pub(crate) const DEFAULT_OUTPUT_SEGMENT_POINT_BUDGET: usize = 8_388_608;
const COMPACTION_REPLACEMENT_DIR: &str = ".compaction-replacements";
const COMPACTION_REPLACEMENT_VERSION: u16 = 1;
static COMPACTION_REPLACEMENT_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Level-fair arbitration state: which level transition compacted last.
/// The next pass starts the rotation at the transition *after* the one that
/// ran last and walks forward (wrapping), so a continuously-triggering
/// transition cannot starve the others (the 4640-segment L1 backlog root
/// cause; `L2ToL2` joined the rotation with W4-T4's terminal-level
/// convergence). Note these tags are not array indices — planning maps the
/// tag back to the transition and rotates by its position.
const LAST_TRANSITION_NONE: u8 = 0;
const LAST_TRANSITION_L0_TO_L1: u8 = 1;
const LAST_TRANSITION_L1_TO_L2: u8 = 2;
const LAST_TRANSITION_L2_TO_L2: u8 = 3;

type SeriesChunkRefs<'a> = HashMap<SeriesId, Vec<&'a Chunk>>;
type MergeSegmentsOutput<'a> = (Vec<PersistedSeries>, SeriesChunkRefs<'a>);

/// "Is this segment root already visible in the live persisted index?"
/// predicate wired by the engine for C-3 deferred deletion; see
/// [`Compactor::replacement_output_visible`].
pub(crate) type ReplacementOutputVisibility = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CompactionReplacementMarker {
    version: u16,
    source_segments: Vec<String>,
    output_segments: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactionRunStats {
    pub compacted: bool,
    pub source_level: Option<u8>,
    pub target_level: Option<u8>,
    pub source_segments: usize,
    pub output_segments: usize,
    pub source_chunks: usize,
    pub output_chunks: usize,
    pub source_points: usize,
    pub output_points: usize,
    /// Chunks re-emitted verbatim by the non-overlap pass-through fast path
    /// (`try_pass_through_series_chunks`); zero whenever every series took
    /// the decode/merge path. Same accounting scope as `output_chunks`.
    pub passthrough_chunks: usize,
    /// Point total covered by the chunks counted in `passthrough_chunks`.
    pub passthrough_points: usize,
}

#[allow(dead_code)]
#[derive(Debug, Default)]
pub(super) struct CompactionOutcome {
    pub(super) stats: CompactionRunStats,
    pub(super) source_roots: Vec<PathBuf>,
    pub(super) output_roots: Vec<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionLevel {
    L0,
    L1,
    L2,
}

#[derive(Clone)]
pub struct Compactor {
    data_path: PathBuf,
    point_cap: usize,
    output_segment_point_budget: usize,
    /// How many same-level segments one pass may merge; plumbed from the
    /// builder's `source_window_segments` knob, defaulting to
    /// [`DEFAULT_SOURCE_WINDOW_SEGMENTS`].
    source_window_segments: usize,
    l0_trigger: usize,
    l1_trigger: usize,
    /// L2 terminal-level convergence trigger (segment count above which a
    /// same-level convergence pass may run; `0` disables convergence).
    /// Consumed by the `L2ToL2` transition's `count_trigger` in planning.
    l2_trigger: usize,
    next_segment_id: Option<Arc<AtomicU64>>,
    last_compacted_transition: Arc<AtomicU8>,
    /// When wired into a live engine, serializes this compactor's
    /// segment-replacement marker operations against the flush persist
    /// pipeline's registry catalog build. `None` for standalone compactors
    /// (tests, retention rewriters) that own their data path exclusively.
    segment_replacement_lock: Option<Arc<Mutex<()>>>,
    /// Optional provider of the *active* retention cutoff in storage
    /// timestamp units (`None` = retention is not enforced). The L2→L2
    /// candidate filter drops segments whose `max_ts` is already below the
    /// cutoff: retention's next sweep would delete them outright, so merging
    /// them would only rewrite data that is about to disappear. Standalone
    /// compactors (tests, retention rewriters) leave this unset, which
    /// disables the exclusion.
    retention_cutoff_provider: Option<Arc<dyn Fn() -> Option<i64> + Send + Sync>>,
    /// Optional predicate answering "is this compaction *output* segment root
    /// already visible in the live persisted index?".
    ///
    /// C-3 deferred deletion: source segments are no longer removed when the
    /// replacement marker is published. They stay on disk (readable, so a
    /// query whose chunk mapping was evicted by the mmap budget can re-map
    /// instead of failing with `NotFound`) but are hidden from every directory
    /// scan by a per-source-directory sentinel. The marker is applied — sources
    /// deleted — only once every output root has entered the persisted index,
    /// which is the point where the replacement is actually live.
    ///
    /// `None` = unconditional replay: standalone compactors (tests, retention
    /// rewriters) and the *startup* replay (`bootstrap/discovery.rs`), where no
    /// index exists yet and a crash-residue marker must be completed without
    /// waiting for anything. `Some` = gated: a live engine wires the persisted
    /// index read here (see `construction/resources.rs`).
    replacement_output_visible: Option<ReplacementOutputVisibility>,
    /// R-7：L2 收敛候选扫描跳过的损坏/层级不符段计数。L0/L1 仍 fail-fast。
    /// `Arc` 让快照侧（`observability_snapshot_impl`）无需额外锁即可读取。
    l2_survey_skipped_corrupt_total: Arc<AtomicU64>,
}

impl std::fmt::Debug for Compactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Compactor")
            .field("data_path", &self.data_path)
            .field("point_cap", &self.point_cap)
            .field(
                "output_segment_point_budget",
                &self.output_segment_point_budget,
            )
            .field("source_window_segments", &self.source_window_segments)
            .field("l0_trigger", &self.l0_trigger)
            .field("l1_trigger", &self.l1_trigger)
            .field("l2_trigger", &self.l2_trigger)
            .field("next_segment_id", &self.next_segment_id)
            .field("last_compacted_transition", &self.last_compacted_transition)
            .field(
                "segment_replacement_lock",
                &self.segment_replacement_lock.is_some(),
            )
            .field(
                "retention_cutoff_provider",
                &self.retention_cutoff_provider.is_some(),
            )
            .field(
                "replacement_output_visible",
                &self.replacement_output_visible.is_some(),
            )
            .finish()
    }
}

impl Compactor {
    pub fn new(data_path: impl AsRef<Path>, point_cap: usize) -> Self {
        Self {
            data_path: data_path.as_ref().to_path_buf(),
            point_cap: point_cap.clamp(1, u16::MAX as usize),
            output_segment_point_budget: DEFAULT_OUTPUT_SEGMENT_POINT_BUDGET,
            source_window_segments: DEFAULT_SOURCE_WINDOW_SEGMENTS,
            l0_trigger: DEFAULT_L0_TRIGGER,
            l1_trigger: DEFAULT_L1_TRIGGER,
            l2_trigger: DEFAULT_L2_TRIGGER,
            next_segment_id: None,
            last_compacted_transition: Arc::new(AtomicU8::new(LAST_TRANSITION_NONE)),
            segment_replacement_lock: None,
            retention_cutoff_provider: None,
            replacement_output_visible: None,
            l2_survey_skipped_corrupt_total: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn new_with_segment_id_allocator(
        data_path: impl AsRef<Path>,
        point_cap: usize,
        next_segment_id: Arc<AtomicU64>,
    ) -> Self {
        Self {
            data_path: data_path.as_ref().to_path_buf(),
            point_cap: point_cap.clamp(1, u16::MAX as usize),
            output_segment_point_budget: DEFAULT_OUTPUT_SEGMENT_POINT_BUDGET,
            source_window_segments: DEFAULT_SOURCE_WINDOW_SEGMENTS,
            l0_trigger: DEFAULT_L0_TRIGGER,
            l1_trigger: DEFAULT_L1_TRIGGER,
            l2_trigger: DEFAULT_L2_TRIGGER,
            next_segment_id: Some(next_segment_id),
            last_compacted_transition: Arc::new(AtomicU8::new(LAST_TRANSITION_NONE)),
            segment_replacement_lock: None,
            retention_cutoff_provider: None,
            replacement_output_visible: None,
            l2_survey_skipped_corrupt_total: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Overrides the per-output-segment point budget. Exposed through the
    /// `StorageBuilder::with_output_segment_point_budget` knob for deployment
    /// tuning (default: [`DEFAULT_OUTPUT_SEGMENT_POINT_BUDGET`]); also kept
    /// on the compactor for standalone/tests use.
    pub fn with_output_segment_point_budget(mut self, budget: usize) -> Self {
        self.output_segment_point_budget = budget.max(1);
        self
    }

    /// Overrides how many same-level segments one compaction pass may merge
    /// (default: [`DEFAULT_SOURCE_WINDOW_SEGMENTS`]). Clamped to at least 2:
    /// a window below 2 can never select a mergeable pair, which would
    /// silently disable the level's compaction.
    pub fn with_source_window_segments(mut self, segments: usize) -> Self {
        self.source_window_segments = segments.max(2);
        self
    }

    /// Sets the L2 terminal-level convergence trigger: the L2 total segment
    /// count above which a same-level convergence pass may run (a pass also
    /// needs at least 2 eligible small-segment candidates). `0` disables
    /// convergence, restoring the pre-W4-T4 behavior where L2 is purely
    /// terminal. Default: [`DEFAULT_L2_TRIGGER`] (32).
    #[must_use]
    pub fn with_l2_compaction_trigger(mut self, trigger: usize) -> Self {
        self.l2_trigger = trigger;
        self
    }

    /// Wires the provider of the active retention cutoff (storage timestamp
    /// units; `None` = retention currently not enforced). Used only by the
    /// L2→L2 candidate filter to skip segments retention is about to delete.
    pub fn with_retention_cutoff_provider_opt(
        mut self,
        provider: Option<Arc<dyn Fn() -> Option<i64> + Send + Sync>>,
    ) -> Self {
        self.retention_cutoff_provider = provider;
        self
    }

    /// Active retention cutoff right now (`None` when no provider is wired or
    /// retention is currently not enforced).
    pub(super) fn active_retention_cutoff(&self) -> Option<i64> {
        (self.retention_cutoff_provider.as_ref()?)()
    }

    /// Wires this compactor into a live engine's segment-replacement lock so
    /// its marker write/apply phases serialize against the flush persist
    /// pipeline instead of forcing persist to wait out whole compaction passes.
    pub fn with_segment_replacement_lock(mut self, lock: Arc<Mutex<()>>) -> Self {
        self.segment_replacement_lock = Some(lock);
        self
    }

    /// Wires the "output root is already in the persisted index" predicate
    /// that gates applying a pending replacement marker (C-3 deferred
    /// deletion). See the field docs on [`Compactor`]: `None` keeps the
    /// unconditional crash-replay semantics (startup / standalone compactors).
    pub fn with_replacement_output_visibility(
        mut self,
        visible: Option<ReplacementOutputVisibility>,
    ) -> Self {
        self.replacement_output_visible = visible;
        self
    }

    /// Applies every pending replacement marker whose outputs are already live
    /// (see [`Compactor::replacement_output_visible`]); unwired compactors
    /// apply unconditionally. Caller must hold the segment-replacement gate.
    pub(super) fn finalize_pending_replacements_gated(&self) -> Result<()> {
        let gate = self.replacement_output_visible.as_deref();
        self::execution::finalize_pending_compaction_replacements_gated(&self.data_path, gate)
    }

    /// Acquires the segment-replacement gate for the caller's next marker
    /// operations. Returns `None` for standalone compactors without a lock.
    fn segment_replacement_guard(&self) -> Option<MutexGuard<'_, ()>> {
        self.segment_replacement_lock
            .as_ref()
            .map(|lock| lock.lock())
    }

    pub fn compact_once(&self) -> Result<bool> {
        Ok(self.compact_once_with_stats()?.compacted)
    }

    pub fn compact_once_with_stats(&self) -> Result<CompactionRunStats> {
        Ok(self.compact_once_with_changes()?.stats)
    }

    /// R-7：累计被 L2 收敛扫描跳过的损坏/层级不符段数。
    pub(in crate::engine) fn l2_survey_skipped_corrupt_total(&self) -> u64 {
        self.l2_survey_skipped_corrupt_total
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
#[path = "compactor/tests.rs"]
mod tests;
