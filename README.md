# 周转箱清点站（Box Counting Station）

用合成 UTF-8 JSON 流重建「周转箱清点站」的可本地反复观察流程，并对题述两个缺陷
（逐字节到达时完整箱件不可见；大批量到达时未确认箱件提前入调度库存）给出
可运行的修复与完整核对证据。

交付报告见 **[`交付报告.md`](./交付报告.md)**（由 `python3 -m station.report`
从 `artifacts/*.json` 汇总生成）。

## 协议

每个车次一条独立 TCP 连接（连接结束后下一车另起）。连接内是若干条**互相独立的
UTF-8 JSON 对象**（紧凑序列化、对象间可带换行/空白；中文与箱号同时支持
直接 UTF-8 与 `\uXXXX` 转义两种表示；`detail` 支持最多 8 层嵌套）：

```json
{"kind":"trip",   "tripNo":"C-SHORT-GOOD", "declaredBoxes":5}
{"kind":"box",    "tripNo":"C-SHORT-GOOD", "seq":2, "boxNo":"BX-箱号-甲-002",
 "detail":{"depthNote":{"level7":{"level6":...{"text":"...八层..."}}}}}
{"kind":"confirm","tripNo":"C-SHORT-GOOD", "declaredBoxes":5}
```

- **审核端**：分帧器在顶层 JSON 对象闭合的同一次 `feed()` 调用内产出帧并同步发出
  `box_visible` 事件；随后即可经 HTTP 按车次查询待确认明细——不必等下一块。
- **调度端**：库存账本只在车末 `confirm` 到达、`declaredBoxes == 已核明细数`、
  且无同箱号冲突时，于唯一提交点变更。空车（申报 0 + 确认 0）合法入账（+0）。
- **失败回执（成因明确、库存不入账、下一合法车照常）**：
  - `declaration_mismatch`：车末申报数与已核明细不符；
  - `conflicting_box_details`：同箱号两套指纹不同的明细（两套证据均留存）；
  - `truncated_record`：连接 EOF 时仍有非空白未闭合残片（半条记录）；
  - 另有 `missing_confirmation` 兜底。
- **隔离与幂等**：失败车待确认明细按 `tripNo` 可查，不与后续车次复用的同号箱并条；
  已成功车次完整重送只返回既有回执（`RCpt-<tripNo>-ok`）并记录重送次数，不重复入账。

## 快速开始

```bash
bash run_all.sh            # 夹具 → 8559 配置矩阵 → 真实 TCP/HTTP e2e → 24k 基准 → 报告
```

分步：

```bash
python3 -m station.scenarios artifacts/fixtures   # 生成合成消息与 manifest
python3 -m station.matrix                         # 整块/全切点/逐字节/空块 × 双编码
python3 -m station.verify_e2e                    # 真实 server 子进程 + TCP + HTTP，65 项断言
python3 -m station.bench                          # 24k 箱 byte/16KiB 预热+5 次中位 + RSS
python3 -m station.report                        # 生成 交付报告.md
```

手动观察：

```bash
python3 -m station.server --tcp-port 9100 --http-port 9101 \
  --event-log artifacts/manual-events.jsonl &
python3 -m station.replay --scenario short --encoding utf8 --mode byte --port 9100
curl -s http://127.0.0.1:9101/trips/C-SHORT-TRUNC | python3 -m json.tool
curl -s http://127.0.0.1:9101/inventory?full=1 | python3 -m json.tool
curl -s http://127.0.0.1:9101/events?limit=50
curl -s http://127.0.0.1:9101/diagnostics
```

重放模式：`--mode whole | byte | burst | chunk:N`（`--burst` 默认 16384）；
也可用 `--fixture-dir artifacts/fixtures/short/utf8` 回放夹具目录中的
`conn_*.jsonl`。

## HTTP 查询面

| 路由 | 内容 |
|---|---|
| `GET /health` | 存活 |
| `GET /trips` | 全部车次状态/回执 code/箱数 |
| `GET /trips/<tripNo>` | 审核视图：每箱序号/箱号/线长/可见偏移/完整记录、冲突、回执、计时、重送次数 |
| `GET /trips/<tripNo>/receipt` | 终端回执（失败含中文成因与证据） |
| `GET /inventory[?full=1]` | 调度账本（总量、已入账车次顺序、箱号→车次/序号） |
| `GET /events?limit=N` | 内存事件时间线（完整 JSONL 在 `--event-log`） |
| `GET /diagnostics` | RSS/VmHWM/ru_maxrss、帧/字节计数 |

## 代码布局

| 文件 | 职责 |
|---|---|
| `station/framer.py` | 字符串/转义感知的增量花括号 JSON 分帧器，O(总字节)，空块 no-op |
| `station/engine.py` | `Station`/`Connection`、审核明细、调度账本、回执、幂等、事件槽 |
| `station/server.py` | 顺序 TCP 清点服务 + 线程化 HTTP 查询面 + JSONL 事件日志 |
| `station/scenarios.py` | 短套件（7 连接/6 车次，覆盖全部结局+重送+隔离）与 24k 规模套件 |
| `station/replay.py` | 合成重放客户端（whole/byte/burst/chunk、夹具目录） |
| `station/matrix.py` | 8,559 个切块配置的逐事件签名/状态快照核对 |
| `station/harness.py` | 拉起真实 server 子进程、空闲端口、HTTP 轮询、VmHWM 读取 |
| `station/verify_e2e.py` | 在线可见性探针 + 双编码真实 TCP 契约 + 事件时序核对（65 断言） |
| `station/metrics.py` | 从事件时间线提取首箱可见/确认偏移与最大待确认数据量 |
| `station/bench.py` | 核心处理五次中位（18 s 门槛）+ 真实进程 TCP/RSS（96 MiB 门槛） |
| `station/report.py` | 汇总产物生成 `交付报告.md` |

仅依赖 Python 3.11 标准库。
