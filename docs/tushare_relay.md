# TradingDataManager 中转数据每日更新

本任务由 TradingDataManager 的离线服务维护。现有在线、离线两个守护进程继续使用原配置。新服务在同一工程、同一 Python 环境内单独运行，避免耗时分页阻塞新闻、交易日历和分钟服务。服务读取本地交易日历，写入独立的 `$TRADING_DATABASE_ROOT/offline/tushare_relay/catalog.sqlite3`，缺省根目录为 `~/TradingDatabase`。不改写原表。

## 调度与首轮

macOS 用户 LaunchAgent 为 `com.tradingdatamanager.scheduler.tushareRelay`。登录加载时运行一次，之后每天 09:50 与 21:35 运行，主机应使用北京时间。机器关机或账户未登录时无法保证按点运行。每次运行扫描自建库起的独立分区，补过去未完成的日期。重复启动通过进程锁拒绝，退出码 75。任务有 45 分钟软预算，剩余磁盘低于 12 GiB 暂停。每个分区完成后单独提交，分页中断不提交半份数据，下一轮从该分区开头重新读取。

- 首次建立基线从本机日历的最近完成交易日开始。未指定日期时 21:30 前按前一天截止，21:30 后包含当天。SSE 休市日继续更新自然日公告与宏观快照。交易日历缺日单独报告，不用星期几推算开市。
- [字典](../offlineDataManager/scripts/service/relay_sync/catalog.json) 覆盖 256 个新增候选，含 4,403 个字段条目。默认自动更新 39 个首批、66 个二期和 16 个按需接口，另补现有 stock_basic 的退市状态，合计 122 项。其余 135 个新增接口可用显式批次或可选规则。字典的 mode 是参考查询形态，实际排程以 [计划器](../offlineDataManager/scripts/service/relay_sync/plan.py) 为准。
- 日线、板块、竞价终态等按交易日取。东财区分概念、行业和地域。TS 成分按板块逐一核对 count。东财成分核对同日板块代码集，这不能证明板块内部一股不缺。两者按代码组分页，避免深度 offset。TS 历史截面的名称和分类仍可能反映当前名称和分类。
- ETF 主档分 L、D、P。份额至少等到次日再取，重复核查最近四天。ETF 份额单位为万份，规模为万元，NAV 与规模可暂缺，保留空值。基金日线成交额千元、申万行业行情成交额万元。社融增量亿元，期末存量万亿元。全部保留原值。
- 财报 VIP、基金持仓按 ann_date 增量，分红兼查实施公告。公告 rec_time 为 00:00:00 表示具体时间未知。报告期、交易日、首次本机采集日与实际发布时间不可互相代替。无事件观察记 no_event，近期回看，没有生成零值或空快照。超过回看期的更正需指定历史日期重核。单独的报告期回补可用 batch，避免将整季反复写入每日库。
- 宏观按统计月/季度及版本保留，回看近期；LPR、无历史参数的名单按采集日保存。旧月份的新采集不代表当时已知。国债曲线请求 1001.CB，接收返回码 101 时要求名称为中债国债收益率曲线，分别核对曲线类型 0 到期、1 即期。编码和数值不强制转换。
- 主日更优先检查竞价快照样本 000001.SZ。TDM_RELAY_TICK_CODES 可指定最多 30 只，逗号分隔。独立竞价队列按当日股票名单补齐其他代码，详见下文。09:30 前抓到的成交摘要不代表能够参与已经完成的开盘撮合。盘后开收盘标签仅供回顾。

## 新增 61 个日更接口

[新增规则](../offlineDataManager/scripts/service/relay_sync/expanded.py) 按返回字段、查询日和分页方式分组。所有规则继续共用原来的限速器、分区和隔离库。现有安装更新代码后，下次日更自动使用这些规则。按默认的首次建库日期追补，显式指定 --start 才向前扩展。手工回填不会改变日更起点。

- 回购、解禁、股东变动和业绩预告等按公告日抓取。解禁日、报告期、增减持起止日保留在数据列里。股东增减持显式取 begin_date 和 close_date，默认字段可能无法区分多次变动。股东和质押明细允许同证券多行，同页完全相同的行和跨页重叠分别隔离。两种十大股东查询依赖中转支持省略股票代码的按公告日查询，不能据此断言所有公司都在当日披露。
- 新股按 ipo_date，风险警示按 pub_date，机构调研按 surv_date，卖方盈利预测按 report_date，研报按 trade_date。行业研报可缺股票代码。实际采集时间和报告日期分开记录。互动问答与调研按自然日回看，内容可晚于业务日。
- 沪深港通标的按四个通道分别请求，variant 使用 HK_SZ、HK_SH、SZ_HK、SH_HK。通达信板块目录和行情分别发布并检查代码差异，不能把行情独有代码当作已获得成分数据。ETF 申赎清单明细和竞价按交易日保留。
- 期货、贵金属、港股及境外序列用自然日观察避免套用 A 股日历。外汇、全球指数、VIX、美国利率与全球财经日历留到次日再取。空表只能说明该次查询没有记录，不能推断休市。HIBOR 空表回看 14 天，最新入库日距今超过 7 天会在日更结果提示。黄金与外汇储备使用 month 参数按统计月保存，保留公告日期。
- 公司基本资料按 SSE、SZSE、BSE 分开保存。基金按 E、O 分开。港股名单只取 L，中信行业成分只取 Y，同花顺板块目录单次提取。无历史日期的接口只记采集日快照。

## 本机配置

在仓库根目录使用项目虚拟环境。将中转 HTTP(S) 根地址与凭证分别放到 `.runtime/relay.url`、`.runtime/relay.token`，仅文件所有者可访问（0600）。配置文件不进入 Git，不读取旧客户端凭证。请求禁止自动重定向及环境代理。明文 HTTP 存在链路泄露风险，生产建议优先使用服务商可验证的 HTTPS。不要在命令行参数、URL、plist、工单或日志中填写密钥。

```bash
.venv/bin/python -m offlineDataManager.scripts.service.service_tushare_relay plan
.venv/bin/python -m offlineDataManager.scripts.service.service_tushare_relay describe --apis sf_month,etf_share_size
.venv/bin/python -m offlineDataManager.scripts.service.service_tushare_relay daily
.venv/bin/python -m offlineDataManager.scripts.service.service_tushare_relay status
.venv/bin/python scripts/install_relay_job.py
```

plan 展示计划范围，daily 按断点过滤后执行。status 检查未尝试和未通过的分区。日志位于 `.runtime/relay-scheduler.log` 和 `.runtime/relay-scheduler.err`。最近结果在 `.runtime/relay_control/daily.json`。退出码 2 表示有缺口、隔离、限流或失败，查看明细。历史告警和本轮状态须区分。移除任务可执行 `launchctl bootout gui/$(id -u)/com.tradingdatamanager.scheduler.tushareRelay`，再将对应 plist 移出 ~/Library/LaunchAgents。保留库文件和原调度器。

## 持续查看下载缺口

在 TradingDataManager 根目录执行以下命令。第一条刷新本地报表，第二条可单独注册当前 macOS 用户的五分钟只读监控。

```bash
.venv/bin/python -m offlineDataManager.scripts.service.service_tushare_relay monitor
.venv/bin/python scripts/install_relay_job.py --monitor
```

本机监控使用独立的 com.tradingdatamanager.scheduler.tushareRelay.monitor 任务，无需凭证。它仅读取计划、分区元数据、进程锁与请求计数，无网络请求。监控需要已有中转库和当前用户登录，随主机休眠暂停。停用时执行以下命令并把对应的 plist 移出 ~/Library/LaunchAgents。

```bash
launchctl bootout gui/$(id -u)/com.tradingdatamanager.scheduler.tushareRelay.monitor
```

- .runtime/relay_control/coverage.csv 列出 257 项，可筛选未尝试、仅无事件、异常未发布、有发布记录、已发布但有异常。行数按发布版本计算，手工分区也在内，不能据此认定历史完整。
- .runtime/relay_control/monitor.json 记录运行状态、最近活动、当日剩余请求数、熔断信息、日历缺口、计划内尚无结果的分区数与所有未通过分区。持有写锁且超过十分钟没有新请求或提交时标记 stalled。检查文件的 at 判断刷新时间。局部日期查询会按指定范围计算待尝试数量，默认监控按日更起点重算。
- 错误输出位于 .runtime/relay-monitor.err。监控只报告状态，重试由日更服务控制，不自行放宽配额或修改已发布数据。

## 批次与增量扩展

已审核计划按指定日期补漏。日期为闭区间，--force 会复核已有版本。无历史参数的接口始终只保存真实采集日的快照。

```bash
.venv/bin/python -m offlineDataManager.scripts.service.service_tushare_relay daily --apis ts_index,ts_member --start 20261217 --end 20261218
```

显式批次使用 `batch --requests /path/to/jobs.json`。最多 500 项。day 是批次标签，实际过滤条件放在 params。同名同日按参数摘要生成独立 manual 分区，避免覆盖每日分区。可在 status 或 latest 视图查到 variant。实时和指定标的接口需要逐项确认服务商的分页、交易时段和可用范围。若网关忽略 limit 并超量返回，任务会停止该分区。

```json
[{"api":"income_vip","day":"20260930","params":{"period":"20260930"}},
 {"api":"cyq_chips","day":"20261225","params":{"ts_code":"000001.SZ","trade_date":"20261225"}}]
```

如需加入每日任务，将经过样本核验的规则保存为 `.runtime/relay.extra.json`，无需编辑调度代码。先运行 plan，确认日期和标的范围。使用独立 id，规则范围改变时使用新 id。SSE 跟随上交所日历，natural 遍历自然日，snapshot 只采当日状态。sparse 只用于确有空日的序列，空表仍不发布。境外市场不能套用 A 股休市日，需考虑当地时区、收市时间和节假日。大范围、高频和逐标的接口请先估算每日请求数与存储增量。

```json
[{"id":"example-chips","api":"cyq_chips","calendar":"SSE",
  "params":{"ts_code":"000001.SZ","trade_date":"{day}"}}]
```

## 查询和验收

```python
from coreClient.tushare_relay import get_relay_partition, get_relay_schema
schema = get_relay_schema("sf_month")
df = get_relay_partition("dc_index", "20261225", "概念板块")
print(df.attrs["checked_at"], df.attrs["params"])
```

`as_of` 可用带时区的 ISO 时间限制本机采集版本。没有通过校验的版本时抛 KeyError，绝不自动联网。结果的行序不表示事件先后，请显式按时间及业务标识排序。SQLite 的 latest 是最近尝试，published 是最近通过的版本，events 是全历史，objects 以压缩 JSON 保存来源字段和原始值。相同内容按摘要复用；读取校验摘要。原始记录的可选列、字段类型、估算值和缺报要结合来源说明。20 个仅见 MCP 的候选缺独立官网文档，释义有推定成分。

```sql
SELECT api,day,variant,state,n,pages,checked_at FROM latest
WHERE state NOT IN ('ok','no_event') ORDER BY checked_at DESC;
SELECT api,max(day),count(*),sum(n) FROM published GROUP BY api;
```

共享限流器使用本机 SQLite 的 60 秒滑动窗口。常规任务按每分钟合计 30 次、每接口最多 10 次运行，其中竞价快照样本最多 5 次。独立竞价任务有单独的提速配置。所有任务共用调用记录，竞价发出请求前按每分钟总量 100 次检查，常规任务仍按 30 次检查。北京时间零点重置本机预算，常规任务每日 1,500 次，竞价回填和补漏另设每日 100,000 次，限五个接口与交易日历。服务端日限额触发时两个队列共同停至次日。实际限制取决于中转商和[官方权限](https://tushare.pro/document/1?doc_id=290)，这些数字是本机保护值，不能约束同一密钥在别处的调用。每次重试消耗额度。429 全局退避，403 只熔断该接口，超时至多三次。HTTP 200 不代表成功，业务 code 需为 0。业务码 200 为请求失败，不能记作无数据。未完成的分页、重复页、类型或范围不一致、异常缩量不更新已发布版本。详见 [批次校验](../offlineDataManager/scripts/service/relay_sync/store.py) 和 [请求控制](../offlineDataManager/scripts/service/relay_sync/transport.py)。

测试使用 `.venv/bin/python -m pytest tests/tushare_relay -q`。在无原始盘点 CSV 的独立仓库里，来源逐项比对会跳过，其余离线测试无需联网或凭证。

### 上市前的分钟占位记录

A 股分钟查询先校验原始窗口摘要，再检查整日 OHLC 都为空且成交量、成交额全为零的日期。仅当本地证券主档确认该日早于上市日期、查询时点已到上市日且当日日线无记录时，接口才从结果中排除该日。排除的日期及行数见返回表的 `attrs['prelisting_placeholders']`，仅请求占位日期时按无数据抛出 `KeyError`。原始数据库、入库行数及 `attrs['gaps']` 中的短日标记均保留。

## 直连与异常复查

TradingDataManager 的中转下载、开盘啦、备用分钟行情使用独立的直连会话，忽略环境代理和 macOS 系统代理。Mac 上每次发送前核对目标路由，若系统选中 utun 等 VPN 隧道则不发送，中转任务保留断点等待后续调度。主机同时有 IPv4 和 IPv6 地址时，无可用路由的地址族不阻断另一族直连。

原 Tushare SDK 客户端启动时，将实际主机、api.waditu.com、api.tushare.pro 和指数研究使用的 datacenter-web.eastmoney.com 加入进程内的 NO_PROXY，SDK 请求前也检查目标路由。同花顺命令行和远端新闻补采在各自的子进程中禁用代理。系统代理、其他应用和 VPN 配置保持原样。路由检查只覆盖本机可见的网络接口，不能识别上游网关的透明转发。

若 TS 目录的 count 与成分组不一致，整日成分只保留在隔离区。若不超过 30 个板块整组缺失或只返回部分成分，复查时按原始日期逐个重取有缺口的板块。只有新结果无后续页、数量匹配、键唯一、范围和字段正确且完整包含旧记录时才替换该组。历史队列对首次数量隔离的分区等待至少 30 分钟后安排一次复核，仍有差异则继续隔离。日更独立复核最近四天。超过自动复查期可用 --force 定向重试。若主表口径发生变化，需复核对应 ts_index 后再校验。具体缺口见 daily.json 的 health.ts_incomplete。正常查询不会返回未通过验收的数据。当前完整率与历史问题请分别查看本轮 outcomes、health.blocked 和 status 的逐项结果。


## 竞价历史与增量

在项目根目录安装两个独立的用户 LaunchAgent，保留原来的日更和只读监控。它们共用 TradingDatabase 的分区、请求限速和熔断记录。

```sh
.venv/bin/python scripts/install_relay_job.py --auction bars
.venv/bin/python scripts/install_relay_job.py --auction ticks
.venv/bin/python -m offlineDataManager.scripts.service.service_tushare_relay monitor
```

### 独立竞价队列的自适应限速

按日接口每个最多 10 次/分钟。逐股快照初始每分钟 30 次，每档至少运行 30 秒且累计 12 次成功请求后才升档，正常依次到 45、60 次。按接口均匀发送，保留全局滑动窗口。每次服务端限流或临时网络错误会将对应接口速率减半，最低每分钟 1 次。限流时按 Retry-After 全局退避，并至少 30 分钟不升档。临时错误后至少 5 分钟不升档。档位跨进程重启保存，恢复时每次最多增加 15 次/分钟。请求成功只说明响应通过传输层检查，入库仍需通过分区校验。

可在 monitor.json 的 quota.auction_pace 查看当前各接口的本机上限和最近一次降速原因。last_error 为历史记录，当前熔断以 quota.gates 为准。监控不发出行情请求。

登录后每两分钟检查一次，每轮最多工作约 25 分钟，使用独立文件锁。睡眠或退出登录期间不能持续采集，恢复后从已入库分区继续。剩余磁盘低于 15 GiB 时让出资源。按北京时间 21:30 切换截止日，避开 09:50 和 21:35 的主日更时段。竞价队列从 2015 年 1 月 1 日起，以 Tushare trade_cal 的 SSE 开市日为准。主任务和竞价队列都能写入同一份分区。已有发布版本自动跳过。

首次运行把交易日历中的最后一个交易日保存为 auction_history_end，重启不移动该边界。历史只回填一次，后续优先处理新增交易日及未完成的缺口。日历只追加缺失日期。按日结果按接口和日期去重，快照另按股票代码区分。两类任务共用已发布记录，即使后续尝试失败，常规日更也不会重新下载已通过验收的分区。只有显式 --force 才会主动复核。历史快照的 no_event 保留为空响应，不重复探测同一股票日，也不计入已发布数。完成的逐日核查保留本地标记，名单变化时只请求缺失代码。

| 接口 | 内容 | 分区与计划起点 |
|---|---|---|
| stk_auction_o | 股票开盘竞价行情 | 交易日，2015-01-05 |
| stk_auction_c | 股票收盘竞价行情 | 交易日，2015-01-05 |
| stk_auction | 股票开盘竞价成交摘要 | 交易日，2025-01-16 |
| etf_auction | ETF 开盘竞价成交摘要 | 交易日，2025-01-16 |
| stk_auction_tick | 股票竞价过程快照 | 交易日和股票代码，按历史返回逐日确认 |

开收盘从目标区间首个交易日开始。另两项以首个实测非空日安排主队列，随后逐日核查 2015 年至该日期前的交易日。early_sessions、early_published 和 early_empty 分别表示早期核查的目标日数、已发布日数和接口返回空表的日数。按日接口从新旧两端交替回填。早期 ETF 有只返回深市代码的日期。某个日期存在分区不能证明该日覆盖全部市场和标的。开收盘行情和成交摘要独立保存，各字段以原接口口径为准。

逐股任务在有成交摘要时使用当日 stk_auction 名单，2025-01-16 以前如没有成交摘要则采用 stk_auction_o。每次查一只股票的 09:15 至 09:30。最新交易日按全名单排队，较早日期先试最多三只活跃样本，有合格快照后再扩大到当日名单。三个队列都有任务时，每十次分配八次给最新日、一次给已确认的历史日、一次给尚待确认的历史日。空响应记 no_event，不填零，不推定历史边界。除历史空响应外，未发布的逐股分区至少间隔 12 小时重查，累计三次后留待复核。历史探测没有合格样本的日期仍有缺口。idle 仅表示本轮无可执行请求。

原始快照保存在 events 和 objects 中。相同时刻的相同行合并，repeat_count 是响应内重复次数。时刻冲突、起止范围异常、毫秒时间与北京时间不符、终价不符均隔离。对照 stk_auction 时以一手 100 股检查末笔快照。若股数有偏差，仅在差额小于一手且金额差不超过 50 元时通过，这是本机对整手和金额取整的容差。更早日期只对照 stk_auction_o 开盘价。不会补造中间时点或改写来源成交量。快照不能用于还原逐笔委托。

```python
from coreClient.tushare_relay import get_relay_partition
ticks = get_relay_partition("stk_auction_tick", "20261225", "000001.SZ")
print(ticks.sort_values("trade_time"))
```

进度在 .runtime/relay_control 下。auction_bars.json 给出四个接口的交易日目标数和未发布数。auction_ticks.json 给出已验证的股票日分区数和最新日进度。outcomes 只统计当前轮。monitor.json 的 auction 记录两个任务最近一次状态及锁占用情况，auction_markets.csv 按日列出各交易所返回行数。查看快照发布和未通过的数量可在 catalog.sqlite3 上执行以下只读查询。

```sql
SELECT day,state,count(*) AS symbols FROM latest
WHERE api='stk_auction_tick' AND variant NOT LIKE 'manual-%'
GROUP BY day,state ORDER BY day DESC;
```

## 补充队列与 Luna 监管

在数据库主机的 TradingDataManager 根目录执行以下命令。第一行只显示接口计划，第二行注册同一用户的增量与历史补数任务，第三行导出当前实库盘点。

```bash
.venv/bin/python -B -m offlineDataManager.scripts.service.relay_sync.supplement --list
.venv/bin/python -B scripts/install_relay_job.py --supplement
.venv/bin/trading-data query get_relay_inventory --output .runtime/relay_control/inventory.csv
```

- 主日更、竞价和股票及 ETF 分钟保持各自入口。其余 134 个目录接口由独立任务 `com.tradingdatamanager.scheduler.tushareRelay.supplement` 管理。随用户登录加载，每两分钟检查，单次约 25 分钟，碰到主日更让行。数据库主机离线时不能采集，恢复后继续扫描。采集和写库只在 TradingDataManager 运行。
- 每个接口按时间、证券或交易所轮转。首次优先未尝试接口，随后检查最新日期和较早的缺口，历史起点为 2015 年。主档按已有的实际采集范围展开，缺少过期合约、退市标的或历史代码时不能推断全市场覆盖。已发布的历史不重复拉取，近期披露、空响应和月季数据按修订窗口重新核查。空响应标记为 `no_event`，仅表示这一次没有数据。
- 期末分区用自然月末、季末、年末或报告周的周五。公告类按返回的公告日，报告期不能用作历史上可获知数据的时刻。全量清单和转债事件集按实际采集日保存版本。9 个实时接口只在已确认的当日交易时段采集可用样本，不能回放历史。盘中轮询、主档缺失和接口限频均可能导致覆盖不足。港股、期货、期权的分钟原始记录按代码、自然日存于通用目录，保留源时间，不套用 A 股的交易时间。
- [期货合约清单](https://tushare.pro/document/2?doc_id=135)分交易所请求，每页上限 10,000。跨页重复或同一市场同一合约代码重复均不发布。[期货品种周报](https://tushare.pro/document/2?doc_id=216)核对返回的报告周编号。其他接口同样核对分页、字段、请求范围和异常缩量。只有全部页验收后才开始按日期发布。错误响应不会覆盖已发布版本。
- 补充任务本机上限为每分钟 12 次、北京时间每天 12,000 次，仍受各接口频率和所有任务的共享限额约束。每次实际 HTTP 请求均先登记。共享限流后遵守服务端等待期，恢复时滚动 60 秒内合计最多 130 次，此后每满 24 小时未再触发共享限流，上限增加 5 次，最高 280 次。这些只是在本机设置的上限，不代表中转商承诺的额度。
- 只读进度在 `.runtime/relay_control/supplement.json`。其中 `active` 是当前任务，`blocked` 是本轮排程时缺少的主档、未到交易时间或近期异常，`accepted_rows` 是本轮写入量。总量以实库盘点为准。`supplement.pause` 存在时在分区边界暂停，移除后下一轮恢复。权限、重复页及字段异常需查明原因，禁止直接修改发布标记。外盘未挂载时历史分区停止写入。Luna 的五分钟检查独立于数据库日更，停止临时监管不会移除增量任务。

### 美股 ETF 日线

实测 `us_etf_daily` 不指定证券代码时返回的行情中含普通股。原始记录仍在库中，读取接口拒绝无代码查询，分区目录将原有混合结果标为 `quarantine_scope`，不计入可用行数。任务从 `us_etf_basic` 选择有上市日期的基金，并要求已退市基金有明确退市日期。每次只请求一个代码，校验日期、代码与唯一性。清单日期不完整的基金仍需核验，单只基金发布不代表全市场覆盖。

先用 `get_relay_partitions("us_etf_daily", start_date, end_date)` 查找已发布的代码，再用 `get_relay_range("us_etf_daily", start_date, end_date, variant=ts_code)` 读取。回测时检查返回数据的覆盖范围及缺口。

## 主日更建库日前的历史回填

历史队列与主日更共用已发布分区，不改动主日更的 `first_day`。在数据库主机的 TradingDataManager 根目录运行以下命令。第一条只读生成计划，第二条注册独立用户任务。

```sh
.venv/bin/python -B -m offlineDataManager.scripts.service.relay_sync.history --plan
.venv/bin/python -B scripts/install_relay_job.py --history
```

- 任务 `com.tradingdatamanager.scheduler.tushareRelay.history` 在登录后启动，每两分钟检查。未安装常驻任务时，可用 `history --limit 1` 形态的小批次先验证一项完整请求，命令中的模块名与计划命令相同。运行中的任务通过 `history.lock` 防重。占用主日更锁时、日更保留时段、共享冷却或低磁盘空间时让行。常规轮换约 25 分钟，长分页可延长，仍服从日更让行。暂停文件为 `.runtime/relay_control/history.pause`，补充任务的全局暂停文件 `supplement.pause` 也会使历史任务让行。
- 起点为 2015 年 1 月 1 日，日级截止为本机主日更登记起点的前一天。国内股票交易日取本地 SSE 日历，公告和海外观察等按原接口规则，月季按已结束的统计期及原规则。主日更 122 项中，20 项采集日快照无法历史回放，5 项归竞价专项，其余 97 项交由此队列。每日增量由现有服务接续。主题成分依赖同日的已发布目录。未具备依赖的分区等待后续轮次。
- 港股日线在 97 项内。另对补充队列的美股日线、两地复权行情、两地复权因子与两地交易日历共 7 项协同回填。这 7 项不重复计入接口总数。日线和复权只在相应市场已确认开市的日期请求。各队列以共同的接口锁及发布记录防止重复抓取。缺失日历时等待，日历查询逐年分批，每批至多 31 个自然日。逐代码财报、ETF 和其他补充数据仍归补充任务管理。
- 两个任务共用同一补充请求池及全局限额，独立进程不会增加预算。长分页先在内存校验，通过后才发布。历史任务要求已登记的 My Passport 在线且冷库存在。2026 年以前的载荷写入冷库，写后核验，版本与断点在内盘。断盘、空间不足、暂停或限频均不将未完成的请求记为成功。重新执行时跳过已发布分区。无事件、空表、隔离、字段错误及权限异常分别保留，需结合源端范围复核。
- `.runtime/relay_control/history.json` 中 `coverage_at` 为当前轮的计划快照时间，`coverage` 按接口、日期或报告期及分组计数。`await_calendar` 需要市场日历，`closed` 是已确认休市，`unattempted` 尚未尝试。`outcomes` 按本轮请求计数，一次日历请求可发布多日。`review` 仅表示本轮没有可直接执行的任务。使用 `--plan` 刷新只读统计。监控输出 `monitor.json` 的 `history` 和 `supplement` 字段分别展示进程锁与停滞状态。
- 已发布版本继续用 `get_relay_partition` 或 `get_relay_range` 从 TDM 读取。月度和季度使用精确分区键，例如 `get_relay_partition("cn_gdp", "2026Q1")`。早期公告、历史股票范围及旧板块名应单独审计，返回非空不能证明全历史齐全。

## 扩展历史与原库核验

在仓库根目录运行以下命令。前两个命令只读业务库，第三个命令输出独立清单。原始 CSV 使用本机盘点文件，仅需接口、名称、HTTP抽样三列。

```bash
.venv/bin/python -B tools/data_checks/audit_tushare_legacy.py
.venv/bin/python -B -m offlineDataManager.scripts.service.relay_sync.history --plan
.venv/bin/python -B tools/data_checks/report_tushare_history.py /path/to/接口明细.csv
```

- 原库扫描结果为 `.runtime/relay_control/legacy_coverage.json`。22 项原库中，13 项依据缺日、交易所或新闻来源缺口、早期未覆盖区间及异常行数生成补采请求。资金流向以同日行情数量的 90% 为复核阈值，融资融券明细与相邻有记录日比较。阈值只用于排查。事件、跨境休市和分组差异均可能产生合理空日。原库有变化时重新生成报告。
- `history` 同时轮转 29 项扩展接口和上述 13 项补采。原库指数清单包含在 29 项内。可查询的日期从 2015 年开始，并随可用交易日历推进。新日期由同一历史任务补入。最近空日有一次延迟复查机会。日历缺失、档案盘离线、限频或日更时会让行。已经发布的日期和分组作为断点，空日与失败分别记录。扩展的 `extended` 统计只覆盖已经尝试的分区，`review_dates` 代表原库候选日期数。
- 按代码补采时轮转不同证券，并穿插已尝试证券的早期数据。南华指数按[官方代码表](https://tushare.pro/document/2?doc_id=468)逐代码请求，保留源交易日期。港股持股明细使用同日汇总代码逐股请求，分组为 `disclosed-00005.HK` 等。披露数可能小于汇总人数，不能据此推断余下参与者。未分组的整日请求仍保留历史错误。
- 首次业务拒绝的接口可通过 `.venv/bin/python -B -m offlineDataManager.scripts.service.relay_sync.eligibility` 单次复核。每次只请求样本，共用限频和暂停机制。结果写入 `eligibility.json`，已完成的检查会跳过。收到样本后需验证字段、请求范围和分页规则才能正式发布。业务拒绝无法证明该接口没有历史记录。
- `.runtime/relay_control/history_inventory.csv` 汇总原库范围、中转发布状态、日期、行数和复测反馈。日期跨度不能证明中间无缺口。全市场、单证券、事件集和采集日快照有不同口径。实时接口不回放，个人操作与工具不加入下载队列。
- Tushare 补采分区独立保存，沿用冷热分盘及校验机制。原库读取函数仍返回原库版本。查询补采数据请使用下列接口，勿把原库和补采同日数据直接相加。

```python
from coreClient.data_provider import get_relay_inventory, get_relay_partitions, get_relay_range

overview = get_relay_inventory(["moneyflow", "shibor", "ccass_hold_detail"])
keys = get_relay_partitions("fut_index_daily", "20180101", "20181231")
copper = get_relay_range("fut_index_daily", "20180101", "20181231", variant="CU.NH")
reported = get_relay_range("ccass_hold_detail", "20261225", "20261225", variant="disclosed-00005.HK")
```

## 按大类顺序回填

在 Mac mini 的项目根目录创建空文件 `.runtime/relay_control/history.ordered`，由原有的 `tushareRelay.history` LaunchAgent 在下一轮读取。切换前应先等待在途请求提交，确保独立的 supplement 已退出。标记存在时，独立 supplement 下载入口会退出，避免并发轮转。主日更及其 `first_day` 保持原配置。分钟、竞价、实时采样及 Luna 的开关独立管理。此模式不会另行运行补充队列的实时采样及快照刷新。

[大类顺序和接口表](../offlineDataManager/scripts/service/relay_sync/ordered_history.py) 保留 13 类共 247 个条目，其中 240 项参与下载，7 项周月线由日线合成。每个下载组提交一批后重新检查同一个接口，直到没有可执行的日期、标的或分组，再处理下一项。重启后按同一顺序查询已发布记录与尝试日志。遇到接口错误、依赖未满足或冷却期时保留记录，后续轮次重新评估。全局配额、日更、缺盘和低空间保护仍然生效。覆盖检查仍须区分无事件日期、未查询、隔离、权限及已发布状态。

### 首次取数和历史起点

[起点预检](../offlineDataManager/scripts/service/relay_sync/history_bounds.py) 由上述有序队列逐个接口执行，统一查找 2015-01-01 至本轮历史截止日内可取得的第一期。已入库的首末日期与中间各期是否完整分别核算。先复用两块盘上的已发布数据、原库核查结果和查询断点。无需额外定时任务。

- 全市场日期区间先按最长 365 天查找有记录的区间。返回任意一条合规日期只能证明该日有数据。继续缩小此前的区间，单独确认候选日，再用不同页长和最长 91 天的区间复核较早时段。早期空响应与已发布数据或未解决的失败冲突时，保留更早任务。取数阶段仍执行完整分页、日期、代码及字段校验。
- 按证券、指数或分组取数时，先查各自上市、退市和已覆盖日期，从最早的待查窗口开始。已有区间下载能力的接口直接把首批查询作为正式下载。报告期、公告日、解禁日等口径不一致时沿用原始分区字段。月度和季度数据保留多期合并查询。
- 区间参数不生效、返回越界或无可靠结果时，适用的 A 股接口用两只长期上市股票交叉核查，其余按年、月、日安排真实请求。样本只能调整查询顺序。仅支持单日的接口保留样本之间的日期。依赖成员列表的接口按同日已发布列表取数。快照没有历史起止日。
- 原库缺口以跨盘核查表为准。接口已覆盖目标起点时只补缺。若原库首条记录之前还有待查日期，支持区间的接口会先核查数据源。发现较早的原库数据或未处理异常时，撤销与之冲突的起点限制。

区间和样本探测记录保存在目录库 `settings` 的 `history_bounds:v1:` 键下。未通过正式入库或原库核验的候选日不计入进度。限频、中断和临时故障保留已完成的探测窗口，重启时复用。监控页的 `/api/status` 返回 `startMethod`、`startState`、`since` 及实际 `start` 和 `end`。状态为空表示没有单独的探测记录，部分接口直接按窗口取数。原有日更起点及分钟、竞价、周月线策略保持不变。

在项目根目录查看下一批，不发网络请求。

```sh
.venv/bin/python -B -m offlineDataManager.scripts.service.relay_sync.history --plan
```

运行状态记录于 `.runtime/relay_control/history.json`。查看 `category`、`api`、`batch_start`、`batch_size`、`pages`、`last` 和 `blocked`。覆盖计数为选取请求时的快照，`outcomes` 按本轮批次数统计。实际进度以 `get_relay_partitions` 和 `get_relay_range` 为准。创建 `history.pause` 可在检查点暂停。移除 `history.ordered` 后，下一次启动恢复轮转模式，独立 LaunchAgent 的启停仍须按本机设置管理。

[区间取数](../offlineDataManager/scripts/service/relay_sync/history_batch.py) 只合并相邻未查询区间。新股按自然年内的申购日期取数，按 `ipo_date` 分区。ST 名单每批最多 20 个交易日，盘前股本使用全市场单日大页。GDP 按季度，CPI、PPI、货币供应、PMI 与社融按月。短页继续探测下一偏移量，按返回日期及业务键校验后分区提交。发现缺期、重复或范围错误时缩小请求，必要时退回单日或单期。历史新股空区间不会直接整年标成无事件。跨盘读取应核对结果中的 `observed_days`、`failed_days` 和 `no_event_days`。

## 下载前核查和本地合成

每次历史进程取得全局锁后，先通过 [本地检查](../offlineDataManager/scripts/service/relay_sync/local_coverage.py) 核对已发布版本及对象索引。内盘或已登记的 My Passport 上有对应对象即可复用。缺盘、卷标不符或已发布对象找不到时停止派发。对象存在检查与读取时的内容校验分开执行。检查摘要写入 `.runtime/relay_control/history_presence.json`，监控页按启动时刻显示两盘分区数。

[原库核查](../tools/data_checks/audit_tushare_legacy.py) 通过跨盘只读接口检查基础、行情、开盘啦、新闻、指数等 22 张表。截止日期或源文件状态变化后重新生成 `legacy_coverage.json`。存量补缺按日期、市场、新闻来源和异常行数判断。融资融券的附加市场从原库首条记录起核查，避免把更早的沪深数据重复下载。另按指数代码和日期排除已有完整价格、成交量额的指数日线，权重仅接受官方来源、成员数和权重汇总通过检查的快照。估算权重、少数 ETF、部分指数估值或仅两个期限的利率数据均不能代表全市场或全字段覆盖。

已发布的接口、日期和分组在历史队列中跳过。日更仍可按自己的规则接收修订。缺字段修复、数量异常、无事件的延迟披露及空响应复核有单独的条件。单次查询只能取得整日截面时，部分缺失仍可能要求重新请求当天，原库只读。已发布的中转分区与原库记录分别统计。

以下行情不再向中转请求，旧分区保留供查验。

- 股票 `weekly`、`monthly`、`stk_weekly_monthly`、`stk_week_month_adj` 由日线和复权因子合成，通过 `get_week`、`get_month` 读取。用 `qfq=False` 读取原始价格。
- 指数 `index_weekly`、`index_monthly` 由指数日线合成，使用 `get_index_weekly`、`get_index_monthly`。
- 期货 `fut_weekly_monthly` 使用 `get_fut_period(start_date, end_date, freq="week", ts_code=None, as_of=None)`，按需汇总已入库的 `fut_daily`，月线传 `freq="month"`。MacBook Air 可通过同名远程白名单调用。按最后交易日筛选，从周一或月初开始取数，截至查询终日，末期可能仍在形成。未查询或失败的工作日记录在 `attrs["gaps"]`，相关周期跳过。无事件日期与合约上市前或到期后日期不补零。`trading_days` 记录该合约实际出现天数。
- 期货库存及交易周报、月度宏观指标等独立统计继续保留。

## 高速回填与只读监控页

Mac mini 的 [实时监控网页](http://127.0.0.1:18763/) 由独立的用户 LaunchAgent 提供。首次安装使用以下命令，重复执行会保留已有配置。

```sh
.venv/bin/python -B scripts/install_relay_job.py --dashboard
```

网页服务只监听本机回环地址。可读取任务状态和登记库，不读取中转凭据，不发起下载，也不会开启 Luna。浏览器每 5 秒请求一次状态，最近 60 秒的行数和分区数根据已发布记录统计，请求次数包含重试、空响应和分页。图表以抓取时刻为终点，按一分钟分桶。可切换 15、30、60 分钟视图。导出 CSV 覆盖当前筛选后的全部页。按大类查看 247 个接口，不包括独立的竞价和分钟队列。

有明确基准的接口按交易日、自然日、报告期及必要分组计算已查比例。无事件日期按已查询统计，空响应、异常、数量隔离保留待核。股票历史列表 `bak_basic` 的目标日期全部核查后显示“下载结束”，只标注实际入库的最早和最晚日期。已复查两次均为空且早于最后入库日的日期计入核查进度，保留原始记录，不视为有数据。原库补缺、复杂标的范围等缺少可靠分母时展示已发布单元，原库行数在详情中单列。首末分区之间可能有缺口。下载可以乱序完成，补采行数按已发布分区统计，首末日期同时参考可核实的原库记录。

同时存在 `.runtime/relay_control/history.ordered` 和 `.runtime/relay_control/history.fast` 时，下次历史进程启动进入高速模式。移除后一个标记后下一轮恢复顺序单线程。高速模式在一个接口内部并行处理独立日期，每批最多规划 256 个单元，最多 24 个工作线程，每个线程独立使用 HTTP 连接，单一协调线程复核断点并写入 SQLite。跨日期、有关联依赖、复杂分组与原库复核仍使用各自的校验流程。网络请求前检查暂停、日更、磁盘和限流条件。

在高速模式基础上创建 `.runtime/relay_control/history.parallel`，下一轮最多同时运行 20 个下载组。各组按大类顺序领取不同接口，同一轮每个接口只由一个组负责。每组预留 1 个请求线程，支持独立日期并发的批次每组还能借用最多 4 个空闲线程，批次结束后归还。合计最多 24 个请求线程。外盘对象和内盘目录的发布仍按顺序执行。

各组排队领取请求机会。接口单独冷却时其他组继续取数，所有请求仍由同一账本核验单接口频次、共享上限和每日预算。20 个组共用每分钟 120 次的本机上限。独立日期发生临时错误，保留失败日期的重试间隔，优先尝试本接口其他日期一次。再次遇到临时错误时可领取下一接口。共享限频或主日更占用时各组一起让行。历史回填使用 launchd 默认调度，主日更与其他服务的调度方式保持不变。

历史补采沿用旧下载器的 `limit + offset` 循环。固定查询范围，第一批从偏移量 0 开始。每次满页将偏移量增加一页，有后续标志或疑似截断的短页按实际返回行数前进。分页先验收后按日期写入，重启时从未入库的日期继续。未完成的批次从头翻页，避免数据变动使旧偏移量失效。

- `stk_premarket`、`stk_nineturn`、`bak_daily` 按连续缺口合并最多 12 个交易日。没有更新分区的尾段可只传起点，补洞时设置终点。缺交易日、同日重复代码、异常缩量或页间重叠时，缩小范围重试。
- 利润表、资产负债表、现金流量表、预告和快报的 VIP 接口按公告日合并最多 90 天，保留不同报告期。这 5 个接口、VIP 财务指标、VIP 主营业务和 9 个按股票查询的接口的历史批量请求均优先尝试每页 5,000 行，保留单接口回退和短页检查。单股票筹码分布按上市区间和年度内连续缺口取数。
- 普通版财报在高速队列使用[多股票分组](../offlineDataManager/scripts/service/relay_sync/financial_history.py)。根据本机中转的样本行数设置批量上限。利润表、资产负债表和现金流量表每批最多 100 家，预告 300 家，快报 1,100 家，审计意见 400 家，财务指标 60 家，主营业务 30 家，[管理层薪酬与持股](https://tushare.pro/document/2?doc_id=194) 从 6 家起步。薪酬与持股按上一批每家实际返回行数估算下一批大小，目标接近中转实测的 4,000 行，单次最多扩大一倍，最多 96 家。请求仍传 5,000 行并按实际返回量翻页。普通利润表的 100 股历史样本以 `limit=5000`、`offset=0/5000` 取回 5,000 和 1,397 行，完整的 6,397 行与两组各 50 股独立查询的结果逐行一致。这里的每批股数是本机调度参数，官方[利润表](https://tushare.pro/document/2?doc_id=33)仍建议全市场按期查询使用 VIP 版。
- 中转的实际页长因接口而异。2019 年年报主营业务地区分类样本通过 `fina_mainbz_vip` 返回 8 个满页和 2,079 行尾页，一共 42,079 行。普通版 `fina_mainbz` 的 30 股样本多次只回 150 行，即使请求上限为 5,000，也按 150 行推进偏移。曾因每页 100 行触发 400 页上限的 VIP 分区允许立即用大页复核一次。
- 股票范围按上市、退市、目标日期和已有区间裁剪。六类公告按公告日收录，主营业务、管理层薪酬与持股按报告期收录。普通财务指标先取股票历史，再按公告日归档，以保留跨年发布的往期报告。批量缺席的股票单独复查，漏页、越界和字段异常会拆批。单股异常保留失败记录，连续 8 次失败时让其他接口先取数，异常股票冷却 6 小时后重试。历史补采不覆盖已发布的日分区。
- 每个股票区间全部分页验收后才提交断点。普通财报每 12 家一批落库，市场跨日分页按最多 64 天一批落库。2026 年以前的对象先在外盘落库并回读校验，再提交内盘目录。没有公告的日期压缩为 `financial_windows`，按股票查询时再展开。分区清单的 `attrs["financial_windows"]` 提供覆盖范围，实际数据起止日期仍以有数据的分区为准。
- 上交所每日统计、全球指数、指数公告和股市开户数合并连续缺口，上限依次为 120 个交易日、120 天、180 天和 366 天。
- 起点探测按日期范围保存断点，到达 25 分钟轮换时间时让出任务，下一轮从未核实的范围继续。实际下载的大批次仍保留长分页的额外执行时间。
- 对交易日截面，以待补缺口前后各 6 个已有分区的平均行数估算日期跨度，目标接近 3 页。按接口限制最大天数。申万日线实测翻页会出现字段不一致，单独以接近 4,000 行一页为目标，超过仍按实际偏移翻页校验。单日缺口或回退复查完成后重新估算下一个区间。深市日统计、融资融券标的、指数因子、概念与行业资金流等合并相邻交易日。指数每日指标同时传日期区间和两个边界日期，返回范围必须与预期交易日一致。沪深两融市场日汇总、大盘资金流、转融资汇总可在同一存储区跨年份合并缺口。融资融券汇总只扩展原库审计列出的缺口。
- 涨停梯队 `limit_step`、最强板块 `limit_cpt_list` 和股票异动 `stk_shock` 按交易日合并连续缺口，单批最多 180、145、150 个交易日，每页分别请求 2,000、2,000、1,000 行。三者都要核对每个交易日。缺日和重复键会触发缩小区间复查。异动按证券、周期、原因区分同日多条公告，保留源端的空原因。
- 东方财富板块日线 `dc_daily` 和同花顺个股资金流 `moneyflow_ths` 根据相邻交易日的实际行数预估页数，在 7 天和 8 天内分别选择每次请求可覆盖交易日最多的区间，按实际行数翻页。校验交易日、证券、异常缩量及板块日线单日最低行数后才发布。
- 原库实际首日早于中转首日时，只有原库审计在两个日期都确认有数据，中转首日单独验证成功，此前所有 91 天复查区间均为空，且更早日期没有待解决的失败记录，才采用原库首日作为合并后的起点。保留中转候选日期，不为起点前的日期创建分区。
- 中信行业日线 `ci_daily` 和同花顺板块日线 `ths_daily` 分别合并最多 9 和 4 个交易日。每个交易日都要有返回，逐日校验行情字段、证券唯一性和截面行数。
- 开盘啦题材 `kpl_concept` 的中转实测支持起止日，历史队列先核实首日，再按相邻交易日合并请求，每页申请 5,000 行。东财题材 `dc_concept` 实测忽略起止日，仍按单日申请 1,000 行。两者均逐日校验题材代码。开盘啦题材成分和通达信板块分类实测也会忽略区间，未启用跨日批次。
- 同花顺板块成分 `ths_member` 在历史高速模式按单日全市场查询，每页 6,000 行。中转接受 10,000 行请求，实测最多返回 6,000 行。逐日检查板块和成分代码组合的唯一性。抽查 2026 年 8 月 4 日的 71,556 行，12 页结果与原 72 页的分区摘要一致。
- TS 概念板块行情 `ts_daily` 和分类 `ts_index` 按最多 4 个相邻交易日批采，逐日核对业务键和截面规模。旧版涨跌停统计 `limit_list` 先探测首日，按最多 60 个交易日合并，每页 3,500 行。区间有缺日则缩小范围，整段无数据时复核后记录待查，不发布空分区。
- 同花顺涨跌停榜单 `limit_list_ths` 按五个榜单分别合并未采交易日。必须逐行匹配榜单类型和日期，缺日回退，全空区间按同类型已发布日及分段复查，保留 `empty` 待核。东财热榜 `dc_hot` 的缺代码分区仍保留失败记录，24 小时内暂停相应市场、榜单及新旧标记的组合，其他组合可以继续补采。
- 游资交易明细 `hm_detail`、通达信板块行情 `tdx_daily`、东方财富板块分类 `dc_index` 按相邻未采交易日分页。游资和通达信跨页曾出现重复或日期越界，优先按相邻分区估算接近一页的跨度，溢出仍按实际返回行数翻页。游资按股票、游资名称和关联机构核对唯一性。东方财富按行业、概念和地域分别估算页数、检查返回类型并保存断点。
- `moneyflow_ths` 和 `dc_index` 的连续空区间须用同类型已发布日验证接口能返回数据，再分别复查区间两半及中间单日。全部吻合才按日记录 `empty` 待复核，不计作已发布或已确认无事件。发现记录或校验不符时缩小窗口。
- 个股资金流 `moneyflow_dc` 每次合并最多 8 个交易日，避免每个交易日各取一个几十行的尾页。股东人数、股份回购和高管信息按公告日期合并。出现缺日、截断、越界、跨页重复或异常缩量时缩小范围复查。保留单接口限速及历史共享账本。
- 4 个转融通接口可合并查询历史末端。仅将实测最后日期用于选取区间大小。整段为空时，另查源端最新有数据的记录，复核其后区间和单日样本。复核结果只记录已查无数据，不产生数据分区。最新日期仍取自实际入库结果。
- [担保证券](https://tushare.pro/document/2?doc_id=541)合并多只股票的连续日期区间，长历史通常每批 2 只，短历史按估算行数合并至最多 32 只，每页请求 6,000 行。按代码和交易日校验唯一性，每次最多提交单只股票 183 个自然日的分区，断点记录在 `financial_windows`，读取时仅在交易日展开无数据标记。2026 年以前的数据先写外盘并校验，读取仍使用相同的按代码接口。
- `st` 会返回早于指定起点的数据。分页取完后先和已发布记录核对，仅处理目标日期内缺失的分区。`stk_factor` 和 `stk_factor_pro` 按交易日请求，每页尝试 6,000 行。中转实测可用的大小与官方文档上限分别记录。

监控页首次加载时建立事件及已发布分区索引。后续按新增记录更新，检测到分区替换、删除或目录切换时重新汇总。监控页按组展示最近一分钟请求量、入库量、上一页实际返回量和上限。普通财报只在公司上市至退市期间与目标范围的交集完整核查后，才计入已查股票数。近 15 分钟分页利用率为成功返回总行数除以请求上限总和，包含空页，排除起点探测。可查看和导出满页数、空首页、空尾页、平均返回行数和最近成功响应的 `limit`、`offset` 与实际行数。探测起点的接口显示“探测中”。`history.json` 中的 `lanes` 保存各组状态，顶层为汇总。移除 `history.parallel` 后下一轮恢复单接口高速模式。`--limit` 保留单接口语义。

- 高速队列使用补采池的原有共享请求账本。本机通用接口从每分钟 60 次起，稳定后逐档提升至最高 120 次。保留显式较低上限与共享滑动窗口。每日 172,800 次是本机理论预算上限。中转侧限频、每日额度、Retry-After 和权限限制优先。限频时降档，冷却期结束且连续成功后再升档。普通队列和主日更配置保持原值。
- [分页表](../offlineDataManager/scripts/service/relay_sync/page_limits.py) 记录 192 个接口的单次返回条数及官方文档编号，按接口独立启用。保留全市场截面、按区间取数和原有字段检查。满页或疑似中转截断时，按实际返回条数推进 offset。首屏大页参数被拒绝时按原大小重试一次。对普通版和 VIP 版约束不明的接口不跨版本套用上限。
- [股票历史列表](https://tushare.pro/document/2?doc_id=262) 和 [盘前股本](https://tushare.pro/document/2?doc_id=329) 的文档时间只作为初始参考。有序回填优先采用预检和真实入库结果。股票历史列表可复用此前完成的 2015 年四季抽查与 2016 年逐交易日双次核验。盘前股本已从中转实取并核验 2015-01-05 的首批数据，更早的历史覆盖可能与文档描述不同。
