> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 海工水下机器人档期增量索引与涌浪撤单回滚系统 (`subsea_rov_index`)

面向海工维保调度员的水下机器人（ROV）潜深工期增量索引与涌浪撤单回滚引擎，基于 Python 3.11 纯标准库构建，提供一致性可派潜器世代视图与涌浪超限撤单回滚凭证。

## 核心能力

- **潜器别名并查集与序列去重**：通过路径压缩并查集规范化跨船队日志的 ROV 船体/脐带缆别名（如 `海马号-B` 与 `ROV-HMS-02`），并对增量流按 `(canonical_hull_id, slot_id, seq)` 执行幂等去重与半开 UTC 工期窗 `[start_utc, end_utc)` 校验。
- **潜深-甲板倒排段与配置指纹缓存**：按潜深等级与母船甲板吊车工位构建不可变世代倒排段，所有缓存项绑定当前世代与 `config_hash`。
- **涌浪超限撤单墓碑**：记录有效波高 `Hs` 超限或海况中止产生的不可逆转撤单墓碑，保证已撤消潜次工位在增量重放与世代回滚中均不会重新复活。
- **RRF 多路融合与 IPS 位置纠偏检索**：融合潜深-甲板倒排段匹配分与推进器遥测余弦相似度，通过倒数秩融合（RRF）消除跨路量纲差异，并结合逆倾向加权（IPS）修正甲板工位曝光偏置；无合法潜器时返回显式空池状态码。
- **Welford 稳健特征归一化与批不变性排序**：使用单趟 Welford 方差统计并锁定当前世代参考分布，同时对单条（`batch=1`）与含填充掩码的多候选批推理保持严格批不变性（误差 `< 1e-9`）。
- **SQLite WAL 乐观锁世代切换与回滚**：基于 `BEGIN IMMEDIATE` 与单调版本号乐观锁执行世代切换与回滚，同步失效 `depth_cell_seg`、`rov_window_seek` 与 `rov_dispatch_log` 下游缓存，并生成原子写入的 JSON 调度凭证。

## 快速运行

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行常规调度演示与退化场景演示
PYTHONPATH=src python3 -m subsea_rov_index.cli demo
PYTHONPATH=src python3 -m subsea_rov_index.cli degraded

# 启动 HTTP JSON 服务（默认端口 8000，容器映射 19208）
PYTHONPATH=src python3 -m subsea_rov_index.server
```

## HTTP 接口清单

- `GET /healthz`：服务健康检查与当前激活世代摘要
- `GET /routes`：导出全部 HTTP 路由与方法定义
- `POST /api/rov/delta`：接入潜深工期增量流并更新待发布/当前索引段
- `POST /api/rov/cancel`：提交涌浪超限撤单墓碑并阻断对应工位复活
- `POST /api/rov/snap/switch`：校验 `expected_version` 后原子切换可派潜器世代
- `POST /api/rov/snap/rollback`：校验 `expected_version` 后回滚至目标安全世代并广播配置哈希失效
- `POST /api/rov/seek`：多路召回与批不变就绪度排序检索
- `GET /api/rov/dispatch`：查询并导出配置指纹绑定的可派潜器调度单与撤单回滚凭证

## 容器启动

```bash
docker compose up --build -d
curl -s http://127.0.0.1:19208/healthz
```
