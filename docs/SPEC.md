# 海工水下机器人档期增量索引与涌浪撤单回滚 技术规格书

## 1. 核心数据契约

### 1.1 潜深工期增量 (`DiveDeltaRecord`)
- `hull_name` (`str`): 原始船体/潜器名称或编号，如 `"海马号-B"`、`"ROV-HMS-02"`。
- `aliases` (`list[str]`): 同船体或脐带缆等价别名列表。
- `slot_id` (`str`): 工期档期槽位标识（不可复用已撤消槽位）。
- `seq` (`int`): 单调增量序列号（`>= 1`）。
- `depth_rating_m` (`int`): 最大额定工作水深（米，`> 0`）。
- `deck_bay` (`str`): 母船甲板吊车工位（如 `A-STERN-LARS`、`B-PORT-CRANE`、`C-STBD-MOONPOOL`、`D-AUX-DAVIT`）。
- `start_utc` / `end_utc` (`str`): ISO-8601 时间戳（支持 `Z` 与 `±HH:MM` 偏移），解析为 UTC 秒级半开区间 `[start_epoch_s, end_epoch_s)`，要求 `end_epoch_s > start_epoch_s`。
- `telemetry_vector` (`list[float]`): 4 维推进器与脐带缆遥测特征向量 `[thruster_bus_current_ma, umbilical_insulation_mohm, hydraulic_pressure_bar, gimbal_gyro_stability]`。
- `feature_metrics` (`dict[str, float]`): 精排特征字典，包含 `thruster_health`、`tether_margin`、`crane_clearance`、`ips_affinity`。
- `exposure_propensity` (`float`): 历史甲板工位曝光倾向概率，裁剪区间 `[0.15, 1.0]`。

### 1.2 涌浪撤单墓碑 (`SwellCancelRecord`)
- `hull_name` (`str`): 潜器原始名称（进入前经并查集映射至 `canonical_hull_id`）。
- `slot_id` (`str`): 待撤销潜次工位。
- `hs_meters` (`float`): 有效波高（米），超过 `swell_thresholds.json` 中对应甲板阈值即判定为涌浪超限。
- `tp_seconds` (`float`): 谱峰周期（秒）。
- `reason_code` (`str`): `SWELL_HS_EXCEEDED` / `LARS_RESONANCE_PERIOD` / `TETHER_SNAP_RISK` / `MASTER_ABORT_ORDER`。
- 约束：一旦写入 SQLite `swell_tombstones` 表，该 `(canonical_hull_id, slot_id)` 永久封存，任何后续重放或世代回滚均不可将其重新激活。

### 1.3 签派单与撤后处置 (`DispatchOrder` / `LineDisposition`)
- **签派单请求** (`POST /api/rov/orders`)：
  - `idempotency_key` (`str`，可选)：同一签单请求的重试身份；缺省时按请求体规范化内容生成 `REQ-<sha256前16位>`，若提供 `order_id` 则使用 `ORDER:<order_id>`。
  - `items` (`list[dict]`，必填非空)：单内潜次行，每行接受 `hull_name`/`canonical_hull_id` 与 `slot_id`（另有 `deck_bay`、`depth_rating_m`、`start_utc`、`end_utc`、`line_id`、`note` 及候选溯源字段）；`hull_name` 经并查集映射为 `canonical_hull_id`，原始拼写随原单保留。
  - `signer`、`deck`、`reason_summary`、`continuation_of`、`epoch_seq`/`active_version`/`config_hash`（缺省取激活指针）。
- **原单不可变**：`dispatch_orders` 一行一单，`order_id` 主键、`idempotency_key` 唯一；签发时间 `issued_at_utc` 仅在首次成功签发时写入，重试命中同一键时原样返回存储行（同 `order_id`、同 `issued_at_utc`），不新增记账。原单 `items_json` 与 `order_digest` 永久保存实际签过的内容。
- **提交时墓碑守卫**：签发事务在 `BEGIN IMMEDIATE` 内先查幂等键、再逐行查 `swell_tombstones`；任一潜次已被确认撤单则回滚并抛 `SLOT_TOMBSTONE_REVOKED`（`details.blocked_items` 列出全部受浪行），原单不落库。该检查不依赖检索期候选快照，因此撤单确认前已召回的候选同样无法签出受浪潜次。
- **撤后处置**：晚到海况记录仍经 `SwellCancelRevService.process_cancellations`（`POST /api/rov/cancel`）进入；本批新插入墓碑的 `(canonical_hull_id, slot_id)` 命中已签单时，系统对该单**每一行**生成处置并追加写入 `order_line_dispositions` 与 `order_adjudications`：
  - 命中墓碑：`verdict="WAVE_REVOKED"`（携带 `reason_code`/`cancel_seq`/`hs_meters`/`tp_seconds`/`revoked_at_utc`），`continuable=false`；
  - 未命中：`verdict="RETAINED_CONTINUE"`，`reason_code="NO_SWELL_TOMBSTONE"`，`continuable=true`。
  - 单级汇总：含部分受浪行为 `PARTIALLY_WAVE_AFFECTED`（一张单同时存在受浪潜次与照常作业潜次），全部受浪为 `FULLY_WAVE_AFFECTED`，无处置记录为 `NO_CANCEL_IMPACT`。
  - 处置只追加、不改写原单；重复撤单批次（无新墓碑）不产生新处置批次；`adjudicate_pending` 按最新处置指纹对账，重复执行不重复记账。
- **接续**：`GET` 台账视图的 `retained_items` 与 `POST /api/rov/orders/{order_id}/continue` 仅返回/签发 `RETAINED_CONTINUE`（且当前无墓碑）的潜次，接续单以 `continuation_of` 链接原单并使用确定性幂等键 `CONT-<order_id>`；无可沿用行时抛 `ERR_NO_RETAINABLE_ARRANGEMENT`。

## 2. 状态迁移与版本传播协议

1. **配置指纹计算 (`config_hash`)**：
   `SHA-256(canonical_json({"code_version": "1.0.0", "epoch_seq": epoch_seq, "policy": policy_cfg, "swell": swell_cfg}))`
2. **乐观锁世代切换 / 回滚**：
   - `active_pointer` 表维护单行 `id = 1` 的 `active_epoch`、`active_version`、`config_hash`。
   - 切换或回滚均在 `BEGIN IMMEDIATE` 事务内执行 `UPDATE active_pointer SET active_epoch=?, active_version=active_version+1, config_hash=? WHERE id=1 AND active_version=?`。
   - 若影响行数为 0，抛出 `ERR_STALE_EPOCH_VERSION` 并回滚事务。
   - 若目标世代的谱系父节点图存在环（由非递归迭代式栈环检测验证），拒绝写入并返回 `ERR_SNAPSHOT_LINEAGE_CYCLE`。
3. **跨模块失效传播**：
   - 世代切换或回滚成功后，更新 `config_hash` 并同步触发 `depth_cell_seg`、`rov_window_seek` 与 `rov_dispatch_log` 的缓存失效钩子。
   - 下游模块在每次读请求时亦校对本地缓存条目携带的 `config_hash` 是否与存储层激活指纹一致，不一致时自动废弃旧缓存并按当前激活世代重建或拒绝旧快照。

## 3. 核心数学定义与数值容限

- **半开区间冲突判定**：两工期 `[s1, e1)` 与 `[s2, e2)` 重叠当且仅当 `s1 < e2 and s2 < e1`；首尾相接（`e1 == s2`）不重叠且总工时严格可加。
- **倒数秩融合 (RRF)**：
  $$\text{RRF}(d) = \sum_{p \in \{\text{seg}, \text{cos}\}} \frac{w_p}{k + \text{rank}_p(d)}, \quad k = 60$$
  任一检索路径原始分数乘以正数常数 $\alpha > 0$ 不改变 $\text{rank}_p(d)$ 与最终排序。
- **裁剪逆倾向加权 (IPS)**：
  $$w_{\text{ips}}(d) = \frac{1}{\min(p_{\max}, \max(p_{\min}, p(d)))}$$
- **单趟 Welford 归一化与批不变性**：
  推理期冻结当前激活世代的参考均值 $\mu_{\text{epoch}}$ 与二阶中心矩方差 $\sigma^2_{\text{epoch}} = \max(0, M_2 / N)$，对非填充有效候选独立计算：
  $$z_j(x) = \begin{cases} 0.0, & \text{if } \sigma^2_{\text{epoch}, j} \le 10^{-18} \\ \frac{x_j - \mu_{\text{epoch}, j}}{\sqrt{\sigma^2_{\text{epoch}, j} + \varepsilon}}, & \text{otherwise} \end{cases}$$
  `batch=1` 单条推理与含填充掩码的 `batch > 1` 混合推理对同一样本得分绝对误差严格 `< 1e-9`。
- **精排权重守恒**：`ranking_feature_weights` 在 `Decimal` 域校验精确和等于 `Decimal("1.0000")`。

## 4. 错误码清单

| 错误码 | HTTP 状态 | 触发条件 |
|---|---:|---|
| `ERR_INVALID_PAYLOAD` | 400 | JSON 非法或缺少必需字段 |
| `ERR_INVALID_INTERVAL` | 400 | `end_utc <= start_utc` 或非法 ISO-8601 时间格式 |
| `ERR_STALE_EPOCH_VERSION` | 400 | 乐观锁 `expected_version` 与当前 `active_version` 不匹配 |
| `ERR_SNAPSHOT_NOT_FOUND` | 400 | 目标回滚或切换世代编号不存在 |
| `ERR_SNAPSHOT_LINEAGE_CYCLE` | 400 | 世代谱系依赖出现环路 |
| `ERR_POLICY_WEIGHT_UNITY` | 400 | 精排特征权重和未精确等于 `1.0000` |
| `ERR_READONLY_STORAGE` | 400 | 持久化路径不可写时拒绝变更写入（只读回退仅可查询） |
| `ERR_DISPATCH_ORDER_NOT_FOUND` | 400 | 查询/接续的签派单 `order_id` 不存在于台账 |
| `ERR_NO_RETAINABLE_ARRANGEMENT` | 400 | 撤后裁定后该单已无任何可沿用潜次，无法签发接续单 |
| `SLOT_TOMBSTONE_REVOKED` | 400 | 签单提交时某潜次已存在确认涌浪墓碑（含并发/晚到撤单与陈旧候选场景） |
| `EMPTY_CANDIDATE_POOL` | 200 | 符合潜深/窗口且未被撤单的合法潜器池为空 |
