# 分钟库与竞价数据

## 读取选择

| 调用 | 来源与口径 | 存储 |
|---|---|---|
| `coreClient.data_provider.get_oneMin` | 既有标准行情，每个完整股票日 240 根，包含复权因子和质量信息 | 每年一个 DuckDB，表为 one_min 和 one_min_days |
| `coreClient.tushare_relay.get_relay_minutes` | Tushare 原始 1min，保留返回的 09:30 行，未复权 | 每接口每年一个 SQLite，表为 bars，按证券和分钟索引 |
| `coreClient.tushare_relay.get_relay_partition` | 五个竞价接口与 Tushare 逐股单日分钟 | 竞价仍在原 SQLite，分钟按代码和日期查年度库 |

三种读取均不联网。两种分钟口径独立，不能直接拼接或据此假定每个交易日都固定有 241 行。
股票分钟的 vol 为股，amount 为元。官方数据字典见[股票分钟](https://tushare.pro/document/2?doc_id=370)和[ETF 分钟](https://tushare.pro/document/2?doc_id=387)。

```python
from coreClient.data_provider import get_oneMin
from coreClient.tushare_relay import get_relay_minutes, get_relay_partition

standard = get_oneMin(ts_code="000001.SZ", start_date="20251231", end_date="20260105")
bars = get_relay_minutes("000001.SZ", "20261208", "20261225")
single = get_relay_partition("stk_mins", "20150105", "000001.SZ")
etf = get_relay_minutes("158000.SZ", "20261208", "20261225", api="etf_mins")
opening = get_relay_partition("stk_auction_o", "20150105")
snapshots = get_relay_partition("stk_auction_tick", "20261225", "000001.SZ")
```

## 目录与切换

本机以 TradingDatabase/offline 为根，移动硬盘下使用相同目录结构。2019–2025 年标准库位于外盘 oneMinute/years，2026 年及以后留在内盘。内盘 oneMinute/years/ACTIVE 标记启用新读取和增量写入。读取先查年度库中已提交的交易日，未迁移的日期可读取当日旧文件。包含缺失年度库的查询会报错，防止外盘离线时返回不完整历史。旧文件仍可用时才可回退到切换前路径。

分年迁移工具为 offlineDataManager/scripts/core/migrate_one_min_years.py。构建时核对原始清单，每个交易日复核全部列的行哈希聚合、证券数和行数，检查重复键及顺序，在同目录发布已验收文件。它不会删除输入或覆盖已经存在的年度数据库。可用 --verify-only 配合年份复核迁移结果。增量写入以交易为单位同时更新行情与日清单。Parquet 仅用于原始归档、导入兼容、暂存或质量附件。独立质量清单与外盘备份不可当作另一套实时行情源合并。

Tushare 新源以 2026-01-01 为界，分盘置于 tushare_minutes 下。内盘 catalog.sqlite3 记录任务和已发布窗口，交易数据在两盘各自的年度 SQLite 中。外盘身份由本机 .runtime/relay_control/minute_storage.json 和外盘 TradingDatabase/.tdm-volume 标记核验。不得在未挂载的同名路径伪造目录。配置与标记不提交到仓库。

## 调度与核验

在已配置中转与介质的 Mac 上执行 `.venv/bin/python -B scripts/install_relay_job.py --minutes`。独立用户任务每两分钟检查，单次最长约 90 分钟，主日更时段主动让行。首次按交易日划分最多 32 天的窗口，每个请求一个代码。日历向后扩展时按新增日期生成单日任务。已通过校验的窗口不会重下。空返回及失败保留状态，间隔 12 小时再试，三次未成功进入复核。Tushare 股票日线存在成交而分钟缺失时，记录 gaps 并安排单日补漏。非标准分钟数保留原始数据并标记 short。核验范围受本地证券名单和日线覆盖限制，不能从任务数推断全市场完整性。

分钟队列优先股票，正常每五个请求中分给 ETF 一个。共用中转的限流记录及熔断。股票分钟从每分钟 60 次逐步提高到 180 次，ETF 最多 60 次，分钟合计最多每分钟 180 次，滚动 24 小时 240,000 次。竞价独立最多每分钟 100 次。合计不超过每分钟 280 次，触发共享限流后按[共享限频规则](tushare_relay.md#补充队列与-luna-监管)从 130 次逐步恢复。限流和临时故障会降速。以上为本地保护值。磁盘不足 18 GiB 时保护性暂停，外盘离线时只排内盘任务。

在每个接口内，先处理到期的单日更新和补漏。之后每四个名额优先取三个近期窗口，另一个沿用原队列顺序。股票优先内盘年份，基金优先 Tushare 主档简称含 ETF 且不含“联接”的标的，均从最近日期向前补。名称仅用于排序。其他基金及更早的历史仍由原队列处理，任一队列耗尽后另一队列可以使用剩余名额。优先顺序使用连接内临时表，不修改已有断点。

过去 10 秒有分钟请求，且滚动一分钟内用量距离共享上限不超过 20 次时，后台竞价快照的请求间隔至少 5 秒。分钟请求停止或共享额度充足时，恢复按原有档位调度。日更与按日竞价不受该间隔影响。单次分钟请求首次遇到临时连接或服务故障时，按共享退避规则重试一次。每次尝试均计入额度，超时最多尝试三次。权限、限流、数据质量问题不走此重试。

进度文件为 .runtime/relay_control/minutes.json。published 是已写入并回读的窗口，symbol_days 是证券与交易日的组合数，rows 是行情行数，bytes 是原始内容序列化长度，实际空间以磁盘统计为准。以下查询在内盘 tushare_minutes/catalog.sqlite3 中运行。

```sql
SELECT api,state,count(*) AS windows,sum(n) AS bars,sum(days) AS symbol_days
FROM jobs GROUP BY api,state;
SELECT api,kind,count(*) FROM gaps GROUP BY api,kind;
```

### 回填并发

默认以 12 个线程并发下载，线程各自复用 HTTP 连接。空闲线程独立取任务，跨页排除已在途的窗口。协调线程统一写库、回读并提交目录，避免并发写锁。出现限流或达到预算时停止派发并处理在途结果。可在分钟任务环境中用 `TDM_MINUTE_WORKERS` 调整线程数（1 到 24），不改变共享的频率及额度上限。进度中的 `workers` 为线程池上限。比较持续吞吐请用相同时间段的已发布窗口数和已入库行数，单次空返回不能视为补全。

股票接口降速时，队列根据两接口各自的当前档位增加 ETF 比例，不绕过共用限额。北交所部分股票返回 15:01 至 15:30 的原始分钟，保留在 Tushare 库中。`after_1500_rows` 标注查询结果中 15:00 以后的行数。只研究常规时段时请按 `trade_time` 筛选。此类窗口按最多 29 个交易日拆分请求，各页通过校验后再合并发布。不要把原始行直接接到标准 240 分钟序列中。
