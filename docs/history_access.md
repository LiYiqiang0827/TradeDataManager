# 历史数据与跨年查询

其他 agent 在 TradingDataManager 根目录运行下列命令。日期首尾都包含，默认从已发布的本地数据读取，查询不会发起下载。

```bash
.venv/bin/trading-data storage
.venv/bin/trading-data providers
.venv/bin/trading-data query get_day --params-json '{"ts_code":"000001.SZ","start_date":"20251229","end_date":"20260109","qfq":false}' --output /tmp/tdm-day.json
```

## Python 调用

```python
from coreClient import data_provider as dp

scope = dict(start_date="20251231", end_date="20260105")
prices = dp.get_day("000001.SZ", **scope, qfq=False, source="database_only")
kpl = dp.get_kpl_list(**scope, source="database_only")
news = dp.get_news(**scope, limit=100, offset=0, source="database_only")
bars = dp.get_oneMin("000001.SZ", **scope)
quarter_hour = dp.get_fifteenMin("000001.SZ", **scope)
auction = dp.get_relay_range("stk_auction", **scope)
print(auction.attrs)
```

| 查询内容 | 入口与边界 |
|---|---|
| 日线、周月线、指标、开盘啦、指数行情 | 按交易日。前复权日线需要最新因子，历史区间也可能访问内盘。静态周月复权表保存归档时的值。 |
| 新闻快讯、要闻、央视新闻 | 按原始发布时间或日期。先合并再按接口排序、分页，默认页大小可能限制总行数。短时间窗口可以传 `limit=None`，长窗口分批查询。 |
| 通达信 1 分钟和 15 分钟 | `get_oneMin` 和 `get_fifteenMin`。按交易日选择年度库或分盘库。股票、ETF 需求须区分来源。 |
| Tushare 1 分钟 | `get_relay_minutes(ts_code, start_date, end_date, api="stk_mins")`，ETF 指定 `api="etf_mins"`。查询未完整发布的窗口可能抛出 KeyError。 |
| Tushare 竞价 | `get_relay_partition(api, day, variant)` 或 `get_relay_range(api, start_date, end_date, variant)`。逐股接口传相应代码变体。按接口真实分区检查可用日期与异常状态，未请求日期不会自动补零。 |
| 权重与成分 | `get_index_weights(index_code="000300.SH", trade_date="20251231")` 取截至该日最近快照，给起止日期时取区间内快照。成分表用 `get_index_constituents`。 |
| 指数研究 | `get_index_research("shibor_daily", **scope)`，表名还支持 `etf_share`、`etf_nav`、`cn_govt_yield_daily`。ETF 净值按净值日。 |
| 旧策略分钟、逐笔 | `get_minute` 和 `get_ticks` 使用当前策略表，`get_minute_legacy` 和 `get_ticks_legacy` 是独立旧表。不要把逐笔或非交易时段审计行拼入标准分钟。 |

`source="database_only"` 禁止线上回退。显式选择 `database` 时保留原有空结果回退规则。SSH 调用 `coreClient.remote_data_provider` 使用固定白名单，远端强制只读，适合在其他机器上访问挂盘的 Mac mini。不能通过远程查询传入本地路径、SQL 或在线数据源。

## 定制 SQLite 查询

```python
from coreClient._paths import offline_data_dir
from coreClient.history_reader import read_sql

df = read_sql(
    offline_data_dir() / "db_cn_basic.db",
    "SELECT trade_date,close FROM tbl_cn_day WHERE ts_code=? "
    "AND trade_date BETWEEN ? AND ? ORDER BY trade_date",
    ["000001.SZ", "20251229", "20260109"],
)
```

使用未限定表名和绑定参数。分区由交易日、净值日、权重快照日、新闻时间等业务列决定。普通查询可直接选取一侧，跨年、无界或无法确定范围的查询合并两边。需要稳定顺序时显式写 ORDER BY。写入、建表、PRAGMA 与显式 main 表访问针对内盘。自定义 SQL 以标准 SELECT 或 WITH 为限，不要通过手动 ATTACH、指定数据库前缀或非标准语法绕过路由。缺盘或卷标不符时先恢复连接，避免误判为没有交易。

## 存储与恢复

- `TRADING_DATABASE_ROOT/offline/history_before_2026.json` 登记热库、归档根目录与分表清单。外盘路径由本机配置解析，卷标校验后才允许访问。2026-01-01 前的历史事实存档，2026 年起的日更继续由 TradingDataManager 写入内盘。股票主档、交易日历、进度和发布索引保留在内盘。
- 只读 SQLite 历史库在关闭写入和日志后以 immutable 模式使用。内盘触发器阻止历史行误写。Tushare 竞价和分钟仍有新增历史，使用独立的可写归档和发布流程。
- 本次外盘 `history_before_2026/recovery_20261227` 保存切换前快照和校验记录。它和冷库共用一块硬盘。恢复时先暂停相应写任务，在新目录还原并核验；新闻要使用切换前补齐的热库增量，后续已发布的更新需单独保留。不要直接用旧快照覆盖现用库。
- 2019–2024 年的非交易时段审计数据在 `one_min_outside_2019_2024.duckdb`。查询 `bars` 表，原件在 `payload`。用 `.venv/bin/python tools/data_checks/one_min_outside.py verify --db <归档文件>` 校验，或用 `restore --db <归档文件> --to <不存在的新目录>` 恢复原文件。
- 运行 `.venv/bin/python -B tools/data_checks/audit_storage_routing.py`，比较有界跨年结果与分别读取两段结果的行数、字段和内容。两侧同时为空不能据此推断原始数据完整。

## 在另一台 Mac 上使用

在装有 pandas、pyarrow 的 Python 环境下从 TradingDataManager 根目录运行。使用 SSH 中指向数据库主机的别名。远端根目录和解释器路径以数据库主机为准。

```python
from coreClient.remote_data_provider import RemoteProvider

root = "/Users/nickzhang/TradingDataManager"
db = RemoteProvider("macmini", root + "/.venv/bin/python", root)
bars = db.query("get_oneMin", {
    "ts_code": "000001.SZ", "start_date": "20251231", "end_date": "20260105"
}, require_nonempty=True)
raw = db.query("get_relay_minutes", {
    "ts_code": "000001.SZ", "start_date": "20150105", "end_date": "20150217"
}, require_nonempty=True)
```

第一条查询是标准分钟，第二条查询只读 Tushare 原始库。未发布的时段会报错。查看返回的 `raw.attrs` 中的 `published_blocks` 和 `gaps`，并对照交易日历检查覆盖。不要混用两个数据源。大批量研究按证券和日期分段，避免一次加载整年全市场数据。

在已挂盘并获准读取历史数据的 Mac mini 上用 `.venv/bin/python -B scripts/install_provider.py` 安装或更新当前用户的只读服务。它通过权限为 0600 的 Unix 套接字接收 SSH 查询，仅返回白名单接口的 Arrow 结果，不监听 TCP，也不提供文件或任意 SQL 访问。重启后自动随该用户登录加载。更新服务端代码后重新执行安装命令以加载新版本。已部署但服务中断时查询会报错，恢复服务后重试。未安装服务的主机沿用原来的直接调度。

### 查补充接口的实际可用数据

```python
from coreClient import data_provider as dp

inventory = dp.get_relay_inventory()
not_tried = inventory.query("status == 'unattempted'")
parts = dp.get_relay_partitions("balancesheet", "20261001", "20261031")
available = parts[parts.published_rows > 0]
if not available.empty:
    item = available.iloc[0]
    rows = dp.get_relay_partition(item.api, item.start_date, item.variant)
```

也可以调用 `db.query("get_relay_partitions", {"api":"balancesheet","start_date":"20261001","end_date":"20261031"})` 从 Air 查询。先查看 `variant`，它可以是股票代码、指数类别、交易所、指标或空字符串。用相同的 variant 传给 `get_relay_range` 可跨盘读取日期区间。对 `stk_mins` 和 `etf_mins`，分区列表返回与日期范围有交集的完整任务窗口，使用 `get_relay_minutes` 获取精确区间。

`published` 仅表示至少有一个已发布分区。`unpublished` 表示已尝试但尚无可用版本。`unattempted` 表示未尝试。`unavailable` 表示目录库无法定位。盘点的 `default_daily` 专指原主日更清单，补充调度请看 `schedule`。先看 `latest_state` 识别最近的异常，再看 `published_at` 确认是否有可用的较早版本。范围首尾不能证明中间没有缺失。

## 已归档的整月在线库和旧策略库

本机 TradingDatabase 根目录的 `closed_storage.json` 登记已封存的整文件、缓存批次和外盘相对目录。运行 `.venv/bin/trading-data storage` 查看卷标、缺失文件和封存库。查询 2026 年 9 至 11 月在线行情以及旧策略 v1 需要接入已登记的硬盘。使用在线模块的 `query_db.fetch_snapshot(trade_date=...)` 或 `sqlite_client.connect(yyyymm, readonly=True)`。v1 继续用 `get_minute_legacy` 和 `get_ticks_legacy`，旧分钟库按日期合并两段。请保留本机逻辑路径，勿自行解析链接后直连。

在线日更继续写未封存月份，游标清理跳过封存月份。标准分钟用 `get_oneMin` 读年度 DuckDB，已入库的 Parquet 仅留作外盘备份。新下载的缓存和暂存仍写内盘。相同日期的备用源重试或相同起止日期的 TDX 正常断点续传会按需从 ZIP 恢复相应批次，不覆盖本地新文件。强制重抓或单股修复不恢复 TDX 旧批次。若需要单独恢复，调用 `coreClient.closed_storage.restore_batch`，传入本机 `offline/oneMinute/provider_cache/YYYYMMDD` 或 `offline/oneMinute/tdx_stage/YYYYMMDD_YYYYMMDD` 的绝对路径。封存清单仅包含经过验证的批次，不会在跨月时自动删除新的文件。
