# 稳定性 / 资源平稳 / 读写路径硬化计划（2026-12-02）

> 状态：**P0 已实施（工作树，未提交）**；P1/P2 待排期。
> 约束：不改变 tsink 的主设计思想——WAL-first、segment/block 不可变、catalog 派生缓存、
> 可见性栅栏、L0/L1/L2 分层压实、tiered storage。只做增量硬化与可观测性补强。
> 依据：`docs/research/2026-11-03-edge-hardening-review.md` + `docs/plans/2026-11-25-visibility-fence-read-deadlock.md`
> + `../tsdb-research/notes/05-comparison.md`（Prometheus/InfluxDB/tstorage/VictoriaMetrics 对照）。

## 1. 目标与非目标

目标：

- 稳定性：异常配置/极端单条目/关闭上限等边界不静默、不塌缩、不放大。
- 资源平稳：缓存、catalog delta、压实输入在长跑与重启后都保持有界、可解释。
- 读写优化：减少锁内深拷贝与重复重读；为后续读路径裁剪提供可观测证据。

非目标：

- 不引入新的存储层（不引入 block cache、per-day index、无 WAL 模式）。
- 不改变公共 `Storage` 语义、WAL 格式、segment 格式、catalog 主文件格式。
- 不为了吞吐牺牲 `PerAppend` 的崩溃安全语义。

## 2. P0：已实施（本轮）

| 项 | 问题 | 改动 | 验证 |
|---|---|---|---|
| C-14 | 单条 series 元数据超过字节预算时，LRU 会把所有更小条目清空，缓存长期塌缩到 1 条 | `CatalogLruMap::evict_over_limit` 在超预算时优先淘汰「自身大于预算」的条目（同类仍按 LRU），再按 LRU 淘汰小条目；只剩最后一条时保留 | 新增 `catalog_lru_evicts_oversized_entry_before_small_entries`；catalog 模块 34 测全绿 |
| C-17 | close 的 128 拍压实上限被静默截断，运维无法区分「已收敛」与「到上限」 | `compact_until_settled` 记录是否真正 settled；到上限仍有产出时 `warn!`，残余工作留给下次 open/后台拍 | 全量 lib 643 测 + 崩溃门禁 80 轮 |
| R-9 | `CatalogPersistMemo::from_disk` 只恢复 `next_seq`，delta 数/字节数每次重启从 0 起算，可跨会话累积到约 2 倍上限 | 启动时统计 `seq > checkpoint_seq` 的 delta 文件数与字节数，恢复 `deltas_since_checkpoint` / `delta_bytes_since_checkpoint` | 新增 `catalog_persist_memo_restores_unabsorbed_delta_counters` |
| X-6 | `CatalogLruMap::get` 在全局锁内 `clone()` 整个 `Vec<PersistedSeries>`，高段数下每拍 delta 指纹重算会产生锁内分配/拷贝 | 缓存值改 `Arc<Vec<PersistedSeries>>`；命中只做引用计数递增；指纹计算在锁外借用切片 | 新增 Arc 指针相等断言；全量 lib 643 测 |

## 3. P1：下一批（建议，需确认后再动）

1. **close 上限计数外露**：当前只有 `warn!`。若要进 `/metrics`/observability snapshot，需要同步
   `CompactionObservabilitySnapshot` 与 `tsink-uniffi` 类型，属于公共 API 增量；单独一批做。
2. **R-5 series 预算估算**：`estimated_series_bytes` 未计 `HashMap` 节点、`PathBuf` 堆分配、
   分配器粒度，实际足迹可达预算 ~2x。建议按实测校准系数，并补 soak 断言。
3. **R-6 指纹重算成本**：每笔 delta 全量重算 series 指纹是 O(series)；高基数部署下可评估
   「按段增量指纹」或「可交换哈希」，但会触及 catalog 格式/启动校验，需单独设计。
4. **R-7 L2 survey 失败隔离**：单个 L2 manifest 损坏会拖停整轮 compaction；可把 L2 候选扫描
   改为逐段容错 + 计数，不影响 L0/L1。
5. **C-17 残余工作可见性**：close 到上限后，建议在下次 open 时输出「上次 close 未收敛」日志，
   避免残余 backlog 被静默带入新会话。

## 4. P2：读 / 写路径优化候选（研究驱动）

读路径：

- 先用现有 `QueryObservabilitySnapshot` 做一次真实 BI 负载剖析：`hot_tier_persisted_chunks_read_total`、
  `merge_path_*`、`select_*_duration_nanos_total` 与实际 segment/block 数对照，确认瓶颈是
  “索引裁剪不足”还是“解码/合并成本”。
- 若确认裁剪不足：优先增强 `time_range_planner`/`chunk_index` 的两级裁剪，而不是引入 block cache。
- 若确认解码成本：再评估「解码块 LRU」；这会增加内存预算与失效逻辑，属于设计级改动（暂不做）。

写路径：

- 维持 `PerAppend` 默认与 `Periodic` 可选；不引入 group commit 改变 ack 语义。
- 观察 `admission_backpressure_*`、`active_flush_*`、`persist_*` 与 seal gate 指标；只有在实测
  证明 seal/压实是瓶颈时才调 `flush_interval_ms` / `seal_min_points` / `l2_compaction_trigger`。
- 压实候选选择继续使用现有窗口上限（16）与 L2→L2 预算；不无界合并。

## 5. 验证矩阵（本轮实际执行）

| 命令 | 结果 |
|---|---|
| `cargo test -j 2 -p tsink --lib catalog_ -- --test-threads=1` | 34 passed / 0 failed / 1 ignored |
| `cargo test -j 2 -p tsink --lib -- --test-threads=4` | 643 passed / 0 failed / 2 ignored |
| `bash scripts/check_crash_consistency.sh` | PASS，80 rounds，55s |
| `cargo fmt --all -- --check` | 通过 |
| `cargo clippy -j 2 -p tsink --lib --all-targets` | 通过；仅 4 条既有 `visibility_read_fence` dead_code 警告 |

## 6. 风险与回滚

- 4 项改动均为局部、可逆；不改变持久化格式。
- C-14 的策略变化会改变极端配置下的淘汰顺序（巨条目优先出局），但不会清空小条目；
  若现场确实需要长期保留单个巨条目，可后续加显式 `min_resident` 旋钮，而不是恢复旧行为。
- X-6 把缓存值改为 `Arc`，生命周期与不可变段语义一致；回滚只需把 `Arc<Vec<_>>` 改回 `Vec<_>`。
