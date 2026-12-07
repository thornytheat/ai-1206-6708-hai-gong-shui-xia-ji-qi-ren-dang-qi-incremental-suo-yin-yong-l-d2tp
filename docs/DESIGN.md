# 海工水下机器人档期增量索引与涌浪撤单回滚 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐（索引增量发布与撤单回滚）
- 工程定位：以 SQLite WAL 事务版本指针与不可变倒排段为核心，连接海工 ROV 潜深工期增量接入、涌浪撤单墓碑隔离、多路召回融合与批不变就绪度排序的纯标准库后端引擎。
- 目标场景：海工维保调度员实时接入多母船 ROV 潜深工期增量流与波高（Hs）观测流，在发布新索引世代或触发涌浪超限撤单回滚后，立刻检索到一致性可派潜器世代视图并生成可审计凭证。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `dive_delta_ingest` | 并查集别名归一、seq 去重与半开 UTC 工期解析 | `CLI ingest` / `POST /api/rov/delta` | `src/subsea_rov_index/dive_delta_ingest/` | `tests/test_dive_delta_ingest.py` |
| `depth_cell_seg` | 潜深等级与甲板吊车工位倒排段构建及指纹缓存 | 内部服务调用与世代刷新 | `src/subsea_rov_index/depth_cell_seg/` | `tests/test_depth_cell_seg.py` |
| `swell_cancel_rev` | 涌浪超限撤单墓碑台账与防复活拦截 | `CLI cancel` / `POST /api/rov/cancel` | `src/subsea_rov_index/swell_cancel_rev/` | `tests/test_swell_cancel_rev.py` |
| `rov_window_seek` | 倒排段与推进器遥测余弦双路 RRF + IPS 纠偏检索 | `CLI seek` / `POST /api/rov/seek` | `src/subsea_rov_index/rov_window_seek/` | `tests/test_rov_window_seek.py` |
| `dive_ready_rank` | Welford 稳健归一与批不变性就绪度排序 | `POST /api/rov/seek` 下游精排 | `src/subsea_rov_index/dive_ready_rank/` | `tests/test_dive_ready_rank.py` |
| `rov_snap_registry` | 乐观锁世代切换/回滚、谱系消环与下游缓存联动失效 | `CLI switch`/`rollback` / `POST /api/rov/snap/*` | `src/subsea_rov_index/rov_snap_registry/` | `tests/test_rov_snap_registry.py` |
| `rov_dispatch_log` | 绑定配置指纹的调度视图与撤单回滚凭证归档及原子导出 | `GET /api/rov/dispatch` | `src/subsea_rov_index/rov_dispatch_log/` | `tests/test_rov_dispatch_log.py` |
| `dispatch_order` | 签派单幂等签发、原单不可变留档、晚到海况撤单的逐潜次撤后处置裁定与可沿用接续 | `POST /api/rov/orders`、`GET /api/rov/orders`、`POST /api/rov/cancel` 联动、`CLI order-sign/orders/order-continue` | `src/subsea_rov_index/dispatch_order/`（兼容扁平模块 `dispatch_order_ledger.py`、`dispatch_ledger.py`） | `tests/test_dispatch_order_ledger.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 跨船队船体与脐带缆别名乱序到达 | 合并顺序不同导致规范潜器 ID 漂移 | 路径压缩并查集配合确定性代表元优先规则（标准编号优先+字典序） | `src/subsea_rov_index/dive_delta_ingest/hull_alias_uf.py` | `tests/test_dive_delta_ingest.py` |
| 相邻工期 `[00:00,06:00)` 与 `[06:00,12:00)` 拼接及混杂时区 | 端点重复计入工时或误判甲板冲突 | 全量归一化至 UTC 秒级半开区间 `[start_utc, end_utc)`，严格校验 `end > start` | `src/subsea_rov_index/dive_delta_ingest/hull_alias_uf.py` | `tests/test_dive_delta_ingest.py` |
| 并发切换或回滚索引世代 | 陈旧请求覆盖新近生效世代 | SQLite `BEGIN IMMEDIATE` 事务内校验 `expected_version == active_version` | `src/subsea_rov_index/core/rov_wal_store.py` | `tests/test_rov_snap_registry.py` |
| 遥测特征大常数偏移与零方差常数列 | 朴素平方差负值开方产生 `NaN` 或零方差除零 | 单趟 Welford 在线均值与二阶矩累积，零方差列安全归零 | `src/subsea_rov_index/dive_ready_rank/welford_scorer.py` | `tests/test_dive_ready_rank.py` |
| 涌浪全撤单后候选池为空 | `max()` 或归一化分母为 0 引发崩溃 | 返回显式 `EMPTY_CANDIDATE_POOL` 与空查询计数，零除零异常 | `src/subsea_rov_index/rov_window_seek/multipath_rrf.py` | `tests/test_rov_window_seek.py` |
| 倒排段分值与余弦分值量纲悬殊及甲板位置曝光偏置 | 单路分值放大垄断排序，尾工位高就绪潜器被压制 | RRF 秩次融合消除线性缩放偏置，裁剪 IPS 权重修正甲板位置倾向 | `src/subsea_rov_index/rov_window_seek/multipath_rrf.py` | `tests/test_rov_window_seek.py` |
| 单条与混长填充批次推理分数不一致 | 批内临时统计随同行候选变化污染单船排序 | 锁定世代参考 Welford 分布并逐项应用有效掩码独立打分 | `src/subsea_rov_index/dive_ready_rank/welford_scorer.py` | `tests/test_dive_ready_rank.py` |
| 政策参数或世代变更后下游缓存陈旧复用及谱系成环 | 读取旧海况阈值下的倒排段或回滚图死循环 | 非递归环检测拦截谱系环，基于 `config_hash` 自动淘汰跨模块陈旧缓存 | `src/subsea_rov_index/rov_snap_registry/epoch_controller.py` | `tests/test_rov_snap_registry.py` |
| 晚到海况记录命中已签派单中的部分潜次 | 一张单混有受浪潜次与可作业潜次；直接作废整单会拖慢甲板接续，只删受浪行又会丢失原单签过的内容 | 原单 `dispatch_orders` 不可变留档；撤单入口在墓碑提交后驱动 `dispatch_order` 对每一行追加 `WAVE_REVOKED`/`RETAINED_CONTINUE` 处置，台账视图与接续单只放行未受浪行 | `src/subsea_rov_index/dispatch_order/`、`swell_cancel_rev/service.py` 钩子 | `tests/test_dispatch_order_ledger.py` |
| 撤单确认与签单并发、检索候选早已召回 | 基于陈旧候选快照签出受浪潜次（TOCTOU） | 签单在 `BEGIN IMMEDIATE` 单事务内先查幂等键再查 `swell_tombstones`，命中即回滚并抛 `SLOT_TOMBSTONE_REVOKED`，候选分数与召回时刻不参与放行 | `core/rov_wal_store.py::sign_dispatch_order` | `tests/test_dispatch_order_ledger.py` |
| 同一签单请求网络重试或并发重放 | 重复记账、`issued_at_utc` 被刷新、出现两张同内容单 | `idempotency_key` 唯一约束 + 事务内先查后写；重试返回存储原单（同 `order_id`/签发时间），8 线程并发重放仅一行 | `dispatch_order/service.py`、`core/rov_wal_store.py` | `tests/test_dispatch_order_ledger.py` |

## 4. 核心一致性与工程不变式
- **版本单调与跨模块传播一致性**：每次世代切换或回滚在 SQLite WAL 单事务内递增 `active_version` 并生成规范化 SHA-256 `config_hash`，随即驱动 `depth_cell_seg`、`rov_window_seek` 与 `rov_dispatch_log` 清空旧指纹缓存并核验现行指纹。
- **撤单墓碑不可逆与幂等重放**：已登记涌浪撤单墓碑的 `(canonical_hull_id, slot_id)` 永久进入拦截集合；重复下发历史增量或回滚到更早世代时，墓碑工位不得复活，重复 `seq` 增量保持幂等。
- **批不变性与权重守恒**：精排权重在 `Decimal` 域校验精确和为 `1.0000`；同一候选潜器在单条评估与填充混合批次评估中的就绪分差值严格 `< 1e-9`。
- **签派单不可变与撤后处置可追溯**：`dispatch_orders` 只插入不更新/删除，原单内容与摘要永久保留；撤后处置以追加行关联 `order_id`，重复撤单与重复对账不产生重复结论。签单幂等键保证同一请求重试返回同一 `order_id` 与同一 `issued_at_utc`；任何签出路径在提交事务内复核墓碑，受浪 `(canonical_hull_id, slot_id)` 一律不可签出。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库离线运行，持久化采用本地 SQLite WAL 与临时文件 `os.replace` 原子 JSON 导出，不依赖外部数据库或第三方算子包。
- 已知非目标范围：不包含实海况卫星气象台实时气象波浪数值预报求解器，波高 `Hs` 与主周期 `Tp` 由外部观测事件接口注入。
