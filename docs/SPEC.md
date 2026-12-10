# 数据契约与接口规范

## 1. 电子束焊脉冲帧（`SeamPulseFrame`）

| 字段 | 类型 | 约束与说明 |
| --- | --- | --- |
| `frame_id` | `str` | 非空脉冲唯一标识 |
| `chamber_id` | `str` | 真空腔室编号（如 `CH-VAC-01`） |
| `pass_no` | `int` | 焊道序号，`>= 1` |
| `station_mm` | `float` | 焊缝工位坐标（mm），默认 `>= 0.0` |
| `pulse_ts_ms` | `int` | 脉冲采集时间戳（ms），需满足 `min_ts_ms <= pulse_ts_ms <= cutoff_ts_ms` |
| `beam_current_ma` | `float` | 电子束流（mA），有限数值，`0..500` |
| `accel_voltage_kv` | `float` | 加速电压（kV），有限数值，`>= 0` |
| `focus_coil_ma` | `float` | 聚焦线圈电流（mA），有限数值 |
| `travel_speed_mms` | `float` | 焊接速度（mm/s），活性帧须 `>= 0.01` |
| `measured_depth_mm` | `float` | 实测焊缝熔深（mm），活性帧须 `>= 0.0` |
| `target_depth_mm` | `float` | 目标工艺熔深（mm），活性帧须 `> 0.0` |
| `spec_version` | `int` | 焊道工艺版本号，`>= 1` |
| `is_tack_weld` | `bool` | 定位焊/起收弧填充标记，`true` 时贡献严格为 0 |
| `is_valid_arc` | `bool` | 有效电弧掩码，`false` 时贡献严格为 0 |
| `vapor_plume_index` | `float` | 金属蒸气羽流/飞溅指数，`>= 0.0` |

## 2. 定点归约与模型参数契约

- 归约标度：`FIXED_SCALE = 10^12`，量化采用 `ROUND_HALF_EVEN`。
- 模型权重维度：`DEFAULT_PARAM_DIM = 5`，依次对应 `[bias, beam_current_z, accel_voltage_z, focus_coil_z, travel_speed_z]`。
- 学习率衰减：`lr(t) = max(min_lr, base_lr / (1 + decay_rate * t))`。
- L2 范数裁剪：当梯度范数超过 `clip_norm` 时按 `clip_norm / raw_norm` 等比缩放。

## 3. SQLite 持久化表结构

1. `weld_spec_versions`：`spec_version`（主键）、`revision`、`status`（`ACTIVE`/`SUPERSEDED`/`ROLLED_BACK`）、`step_index`、`weights_json`、`note`、`created_at`、`fence_epoch`（单调围栏纪元）。
2. `seam_checkpoints`：`batch_key`（主键）、`spec_version`、`revision`、`step_index`、`status`（`COMMITTED`/`RETRACTED`/`ROLLED_BACK`）、`payload_digest`、`active_frames`、`mean_loss`、`weights_before_json`、`weights_after_json`、`shard_totals_json`、`retract_reason`、`created_at`、`fence_epoch`。
3. `spatter_quarantine`：`id`（自增主键）、`batch_key`、`frame_id`、`chamber_id`、`spec_version`、`vapor_plume_index`、`depth_delta_mm`、`reason`、`created_at`、`fence_epoch`。全量历史只追加不删除；当前告警视图仅包含当前 `ACTIVE` 工艺线下 `COMMITTED` 检查点关联的行。
4. `rollback_decisions`：`decision_id`（自增主键）、`from_spec_version`、`target_spec_version`、`active_spec_version`、`from_fence_epoch`、`active_fence_epoch`、`restored_step_index`、`invalidated_batch_keys_json`、`decision_rule`、`reason`、`created_at`，用于归档每次升版/回滚的系统裁决。

### 3.1 工艺版本与围栏纪元（裁决）

- `spec_version` 表达**工艺归属**：回滚到稳定工艺后 `ACTIVE` 行沿用原工艺号（例如仍为 `1`），历史归属不被割断。
- `fence_epoch` 是全局**单调写入围栏**：初始为 `1`，每次 `promote`/`rollback` 严格 `+1`。提交请求可携带 `expected_fence_epoch`，与当前 `ACTIVE` 纪元不一致即返回 `409 FenceEpochConflictError`；同工艺号的滞后微批因此无法污染现行结果。
- 回滚在单个 `BEGIN IMMEDIATE` 事务内完成：失效检查点置 `ROLLED_BACK`、目标工艺号重新 `ACTIVE`（新纪元、`revision=0`）、从幸存 `COMMITTED` 检查点重算整数总账，并写入 `rollback_decisions` 留档。
- 重启后仅按当前 `ACTIVE` 工艺线重放幸存 `COMMITTED` 检查点（受信重放豁免纪元校验），告警计数按当前视图重建，保证重算结果与回滚即时结果逐位一致。

## 4. HTTP JSON 端点契约

### `GET /healthz`
返回 `200 OK`：
```json
{"active_spec_version": 1, "service": "ebw_titanium_weld", "status": "ok"}
```

### `GET /routes`
返回 `200 OK` 及所有已注册路由列表。

### `GET /api/v1/welds/specs`
返回 `200 OK`，包含 `active_spec`、`specs`、`checkpoints_count`、`checkpoints`、`quarantine_count`、`optimizer_state`、`accumulator`。

### `POST /api/v1/welds/commit`
请求体：
```json
{
  "batch_key": "PASS-A-001",
  "cutoff_ts_ms": 1765000010000,
  "micro_batch_size": 4,
  "expected_revision": 0,
  "expected_fence_epoch": 3,
  "frames": []
}
```
响应状态码：首次提交返回 `201 Created`，幂等重放返回 `200 OK`，参数校验失败返回 `400 Bad Request`，乐观锁/版本围栏/纪元围栏/摘要冲突返回 `409 Conflict`（纪元失配错误名为 `FenceEpochConflictError`）。响应体含 `active_fence_epoch` 供生产者续传。

### `POST /api/v1/welds/retract`
请求体：`{"batch_key": "PASS-A-001", "reason": "late_sensor_fault"}`。成功返回 `200 OK`，未知批次返回 `404 Not Found`，已被回滚失效的批次返回 `409 Conflict`。

### `POST /api/v1/welds/rollback`
请求体：`{"target_spec_version": 1, "reason": "spatter_drift_recovery"}`。成功返回 `200 OK` 与 `RollbackDirective`（含 `active_fence_epoch`、`from_fence_epoch`、`surviving_batch_keys`、`decision_rule` 与重建的 `restored_totals`），目标版本不存在返回 `404 Not Found`。回滚后 `active_spec_version` 沿用目标工艺号，`active_fence_epoch` 单调递增。

### `GET /api/v1/welds/specs`（补充字段）
`quarantine_count`/`quarantine` 为当前工艺线告警视图；`quarantine_history_count` 为跨纪元全量审计计数；`rollback_decisions` 为裁决留档；`accumulator` 与检查点对象均带 `fence_epoch`。

## 5. CLI 子命令契约

- `python3 -m ebw_titanium_weld.cli demo`：输出样例提交诊断 JSON。
- `python3 -m ebw_titanium_weld.cli bench --items 400 --batches 10`：输出吞吐、P50/P95 耗时、峰值内存（KB）与线性增长校验结果 JSON。
- `python3 -m ebw_titanium_weld.cli fault-replay`：输出 6 模式等价性与 4 类故障隔离验证结果 JSON。
- `python3 -m ebw_titanium_weld.cli serve --host 0.0.0.0 --port 8080`：启动 HTTP 服务。
