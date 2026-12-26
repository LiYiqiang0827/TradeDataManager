# TradingDataManager 数据读取

- 先执行 `.venv/bin/trading-data storage` 检查本机卷标和已登记的历史库。用 `.venv/bin/trading-data providers` 查看实际参数。
- 优先调用 `coreClient.data_provider` 的 `get_*`。历史研究给支持 `source` 的函数显式传 `source="database_only"`，命令行已经使用此默认值。无需传盘符或按年循环。
- 2026-01-01 是内盘起点。按表的交易日、发布时间或快照日划分。跨年由接口合并，新闻排序、分页在合并后进行。复权价格可能同时需要历史行情和最新因子。股票主档、交易日历、同步断点留在内盘。
- 缺盘时停止依赖历史的分析，报告缺失，不能用仅含近期数据的结果代替。空数据不等于接口已完整覆盖。竞价、Tushare 分钟仍按任务进度发布，标明样本覆盖。
- 自定义查询使用 `coreClient.history_reader.connect_readonly`，表名不加 `main.`。普通 sqlite3 直连、DuckDB 直接打开内盘文件，或 SQL 中写 `main.表名` 只能看到本地部分。不要根据年份自行拼接路径。
- 只从 TradingDataManager 运行日更。沿用现有调度和写入接口。历史静态库已封存，禁止在内盘建同名替代库、绕过写保护或对冷库做全量覆盖。
- 运行只读跨年验收可用 `.venv/bin/python -B tools/data_checks/audit_storage_routing.py`。详见 [分盘读取说明](docs/history_access.md)。

## MacBook Air 取数

- 在 Air 的 TradingDataManager 根目录使用 `~/TideOne/.venv/bin/python`，通过 `RemoteProvider("macmini", "/Users/nickzhang/TradingDataManager/.venv/bin/python", "/Users/nickzhang/TradingDataManager")` 查询。详见[跨机示例](docs/history_access.md#在另一台-mac-上使用)。不需要挂载 My Passport 或登录远端后直接打开外盘文件。
- 标准分钟使用 `get_oneMin`。指定 Tushare 时使用 `get_relay_minutes`，检查返回的覆盖元数据，未发布时报告缺口。数据库写入和更新统一留在 Mac mini。

## 其余 Tushare 接口

先查 `get_relay_inventory()` 和 `get_relay_partitions(api, start_date, end_date)`，用实际返回的 variant 请求分区或日期区间。Air 通过相同的远端白名单接口读取。已发布个别分区不代表全历史完整。日更、共享限频和故障恢复见[补充队列说明](docs/tushare_relay.md#补充队列与-luna-监管)。
