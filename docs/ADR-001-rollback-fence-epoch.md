# ADR-001：回滚后工艺归属与写入围栏解耦（spec_version 与 fence_epoch 分离）

- 状态：已采纳（系统裁决）
- 日期：2026-12-10
- 适用模块：`weld_state_journal`、`chamber_reducer`、`beam_param_step`、`spatter_drift_gate`、`pipeline`、`http_api`

## 1. 背景

钛壳焊道从试验工艺切回稳定工艺后出现四类一致性事故：

1. 回滚把总账（有效脉冲数、定点加权和）清零，而模型熔深权重仍为非零，总账与权重自相矛盾；重启后重放因只按新版本号查找检查点而继续空账。
2. 已回滚工艺产生的飞溅告警仍混在当前告警视图与腔室计数中。
3. 滞后到达的旧微批可能携带旧版数据写入现行结果。
4. 旧实现通过“签发一个全新且更高的 `spec_version`”实现围栏，稳定工艺的版本归属被割断。

## 2. 待裁决的两难

| 方案 | 优点 | 缺陷 |
| --- | --- | --- |
| 回滚即升版（新 `spec_version`） | 版本号单调，旧写因号不同被天然挡掉 | 稳定工艺（如 v1）的历史归属被割断，检查点、告警、权重的工艺血缘断裂 |
| 沿用原 `spec_version` | 工艺归属完整保留 | 同号的滞后微批可通过版本围栏，旧写无法阻挡 |

两个诉求（保归属、挡旧写）被压在同一个 `spec_version` 标量上，互相对立，必须由系统裁决。

## 3. 裁决

把两个正交关注点拆到两个独立标量：

- **`spec_version` 仅表达工艺归属**。回滚到目标工艺时，把该工艺号重新置为 `ACTIVE`（`revision` 归零、权重/步号恢复目标快照），不再签发新 `spec_version`。稳定工艺始终叫 v1，血缘不断。
- **新增全局单调 `fence_epoch`（围栏纪元，初始 1）**。每次 `promote` 与 `rollback` 都严格加一，与工艺号无关。它是唯一的写入世代令牌：
  - journal 提交校验可选 `expected_fence_epoch`，失配抛 `FenceEpochConflictError`；
  - 归约器 `apply_shard` 校验分片纪元，失配抛 `SpecVersionFenceError`；
  - 优化器 `stage_micro_batch` 校验来源微批纪元，失配抛 `GradientFenceError`；
  - HTTP 层统一映射为 `409 Conflict`。
- 同工艺号的滞后微批因携带旧纪元被挡，真正不同工艺号的帧仍由门控的 spec 围栏拒绝，两条防线并存。

## 4. 一致性与留档

- 回滚在单事务内：失效检查点置 `ROLLED_BACK` → 目标工艺号重新 `ACTIVE`（新纪元）→ 用幸存 `COMMITTED` 检查点的整数分片合并重算总账 → 写 `rollback_decisions` 归档（含 `decision_rule`、前后纪元、失效/幸存批次键）。
- 告警：`spatter_quarantine` 只追加不删除（全量审计），当前视图 `list_active_quarantine` 仅联接当前工艺线的 `COMMITTED` 检查点；门控腔室计数在回滚与重启时由该视图重建。
- 重启：`_restore_in_memory_state` 重放当前工艺线幸存检查点（受信重放豁免纪元、仍校验工艺号/维度），并重建设告警视图，累加器 `state_digest` 与回滚即时结果逐位一致。

## 5. 兼容性与性能

- 对旧库采用增量迁移：`ALTER TABLE ... ADD COLUMN fence_epoch INTEGER NOT NULL DEFAULT 1`，旧数据默认纪元 1，不重写历史行；`ChamberShardTotals`/快照的新字段均带默认值，旧 JSON 可直接反序列化。
- 回滚与重启重放为 O(B) 整数加法、O(B) 批次键内存，无二次扫描；`bench` 实测峰值内存保持线性（`linear_memory_ok=true`），单批吞吐与 P95 不退化。

## 6. 后果

- 稳定工艺号在任意多次升版/回滚后保持稳定，便于产线按工艺号追溯；排查旧写污染时改用 `fence_epoch` 与 `rollback_decisions` 定位世代。
- 生产者需从提交响应/`/specs` 读取最新 `active_fence_epoch` 并在后续请求回传；缺省不传时服务端按当前纪元受理（向后兼容），显式传错则被拒绝。
