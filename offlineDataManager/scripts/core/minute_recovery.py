"""Post-close fallback. No paid requests, no TDX sync claims, no partial symbol sets."""

import json, os, sqlite3, fcntl, datetime, hashlib
from coreClient.history_sqlite import connect as history_connect
from pathlib import Path
import duckdb, pandas as pd
from core import one_min_years as years
from core.minute_backup import root, cache, collect, universe
from core.tdx_one_min_store import _record_tdx_partition, _partition_stats
from core.one_min_store import _partition_dir, _manifest_path, SCHEMA_VERSION
from core.minute_control import connect_minute_writer, record_minute_update
from config.settings import (
    ONE_MIN_CATALOG_PATH,
    ONE_MIN_PARQUET_ROOT,
    FIFTEEN_MIN_DB_PATH,
)
from loguru import logger


def daily(day):
    with history_connect(f"file:{root}/db_cn_basic.db?mode=ro", uri=True) as db:
        ref = pd.read_sql(
            """select d.ts_code,b.name,d.open,d.high,d.low,d.close,d.pre_close,d.vol*100 shares,
              d.amount*1000 turnover,a.adj_factor from tbl_cn_day d
              left join tbl_cn_basic b on b.ts_code=d.ts_code
              left join tbl_cn_adj_factor a on a.ts_code=d.ts_code and a.trade_date=d.trade_date
              where d.trade_date=?""",
            db,
            params=[day],
        )
    if (
        len(ref) < 4000
        or ref.ts_code.duplicated().any()
        or ref.isna().any().any()
        or (ref.adj_factor <= 0).any()
    ):
        raise ValueError(f"{day} incomplete daily/factor inputs: {len(ref)}")
    return ref


def raw(c, folder):
    path = str(folder / "*.json.gz").replace("'", "''")
    c.execute(
        f"""CREATE TEMP TABLE feed AS
      SELECT split_part(parse_filename(filename),'.json',1) ts_code, strftime(day,'%Y%m%d') dt,
      day tm, open::double o, high::double h, low::double l, close::double price,
      volume::bigint v, amount::double a
      FROM read_json('{path}',format='array',filename=true,columns={{'day':'TIMESTAMP','open':'VARCHAR',
      'high':'VARCHAR','low':'VARCHAR','close':'VARCHAR','volume':'VARCHAR','amount':'VARCHAR'}})"""
    )


def check(c, ref, day):
    c.register("ref", ref)
    c.execute(
        """CREATE OR REPLACE TEMP TABLE observed AS SELECT *,
        (hour(tm)*60+minute(tm)-if(hour(tm)<12,571,661))::smallint idx
        FROM feed WHERE dt=? AND ts_code IN (select ts_code from ref)""",
        [day],
    )
    q = c.sql(
        """WITH actual AS (
       SELECT ts_code,count(*) n,count(distinct idx) uniq,max(idx) last_idx,
       countif(not coalesce((strftime(tm,'%H:%M') between '09:31' and '11:30'
          or strftime(tm,'%H:%M') between '13:01' and '15:00') and second(tm)=0
          and isfinite(o+h+l+price+a+v) and l>0 and l<=least(price,o) and h>=greatest(price,o)
          and a>=0 and v>=0,false)) invalid, arg_min(o,tm) first_price,max(h) peak,min(l) bottom,
          arg_max(price,tm) last_price,sum(v) qty,sum(a) amt FROM observed group by ts_code)
       SELECT ref.*,n,uniq,last_idx,invalid,first_price,peak,bottom,last_price,qty,amt,
       abs(qty-shares)/greatest(1,shares) dv,abs(amt-turnover)/greatest(1,turnover) da,
       greatest(abs(first_price-open),abs(peak-high),abs(bottom-low),abs(last_price-close)) delta
       FROM ref left join actual using(ts_code) order by ts_code"""
    ).df()
    q["ok"] = (
        q.n.between(1, 240)
        & (q.n == q.uniq)
        & (q.invalid == 0)
        & (q.delta < 0.005)
        & (q.dv <= 0.005)
        & (q.da <= 0.005)
    ).fillna(False)
    # When no closing auction trade occurred, the official close can differ
    # from the last print. Require matching turnover and OHL; retain both in audit.
    close_only = (
        (q.last_idx < 239)
        & (q.n == q.uniq)
        & (q.invalid == 0)
        & (q.dv < 1e-6)
        & (q.da < 1e-5)
        & (q.open == q.first_price)
        & (q.high == q.peak)
        & (q.low == q.bottom)
    )
    q["no_auction_close_difference"] = close_only & (q.delta >= 0.005)
    q["ok"] |= close_only.fillna(False)
    return q


def stage(c, day, work):
    ref = daily(day)
    q = check(c, ref, day)
    # Keep source disagreement visible. Never distribute a daily difference
    # into an earlier minute. A second close must corroborate the date/security.
    from core.minute_backup import crosscheck

    q["source_warning"] = ~q.ok | q.no_auction_close_difference
    q["cross_confirmed"] = False
    q["bj_close_and_value_only"] = False
    flagged = q[(~q.ok) & q.n.notna()]
    verified = crosscheck(flagged.ts_code.tolist(), work.parent.name)
    for i, row in flagged.iterrows():
        extra = verified.get(row.ts_code, {}).get(day)
        if extra is None:
            continue
        price, volume, amount = extra
        # Tencent STAR volume is in shares. Cache stores raw quantity times 100.
        if row.ts_code.startswith(("688", "689")):
            volume /= 100
        q.loc[i, ["check_price", "check_volume", "check_amount"]] = [
            price,
            volume,
            amount,
        ]
        if row.ts_code.endswith(".BJ"):
            # BJ independent endpoint reports lots and close only, not turnover.
            # Require daily turnover to match to rounding, whole tape within range,
            # closing price and either independent volume or exact daily
            # OHLC with <1% volume deviation. Record any disagreement.
            if (
                row.invalid == 0
                and row.n == row.uniq
                and 1 <= row.n <= 240
                and row.peak <= row.high
                and row.bottom >= row.low
                and row.last_price == row.close == price
                and (
                    abs(volume - row.shares) <= max(100, row.shares * 0.001)
                    or (row.delta < 0.005 and row.dv < 0.01)
                )
                and abs(row.amt - row.turnover) <= max(1, row.turnover * 1e-6)
                and row.dv < 0.10
            ):
                q.loc[i, "bj_close_and_value_only"] = True
            continue
        if (
            amount is not None
            and abs(price - row.close) < 0.005
            and abs(amount - row.turnover) <= max(row.turnover * 0.001, 1)
            and abs(volume - row.shares) <= max(100, row.shares * 0.001)
            and row.n == row.uniq
            and row.invalid == 0
            and 1 <= row.n <= 240
            and abs(row.first_price - row.open) < 0.005
            and abs(row.last_price - row.close) < 0.005
            and row.peak <= row.high + 0.005
            and row.bottom >= row.low - 0.005
            and row.delta < 0.015
            and row.dv < 0.1
            and row.da < 0.1
            and abs(row.dv - row.da) < 0.005
        ):
            q.loc[i, "cross_confirmed"] = True
    q.to_csv(work / (day + ".csv"), index=False)
    bad = q[~q.ok & ~q.cross_confirmed & ~q.bj_close_and_value_only]
    if (q.source_warning & ~q.bj_close_and_value_only).sum() > len(q) * 0.05:
        raise ValueError(f"{day}: excessive provider divergence")
    if len(bad):
        raise ValueError(
            f"{day}: {len(bad)} symbols failed OHLC or volume validation: {bad.ts_code.tolist()[:10]}"
        )
    # Previous known close only. Never backfill using a later price.
    c.execute(
        """create or replace temp table grid as
       with full_grid as (select r.ts_code,r.name,r.adj_factor,r.pre_close,i::smallint time_idx,
       strptime(?, '%Y%m%d')+interval '1 minute'*(i+if(i<120,571,661)) as stamp
       from ref r cross join range(240) t(i)),
       detail as (select g.*,o,h,l,price,v,a,
       coalesce(last_value(price ignore nulls) over(partition by g.ts_code order by time_idx rows unbounded preceding),
       pre_close) as last_price from full_grid g left join observed b on g.ts_code=b.ts_code and g.time_idx=b.idx)
       select ts_code,name,?::integer trade_date, stamp as datetime,time_idx,
       coalesce(o,last_price) as open,coalesce(h,last_price) as high,coalesce(l,last_price) as low,last_price as close,
       coalesce(v,0)::bigint vol,coalesce(a,0)::double amount,adj_factor,price is null as synthetic
       from detail order by ts_code,time_idx""",
        [day, day],
    )
    target = work / (day + ".parquet")
    c.execute(
        "copy (select * exclude(synthetic) from grid) to ? (format parquet, compression zstd)",
        [str(target)],
    )
    c.execute(
        "copy (select ts_code,datetime,time_idx from grid where synthetic) to ? (format parquet, compression zstd)",
        [str(work / (day + ".gaps.parquet"))],
    )
    flagged = q[q.source_warning][["ts_code"]]
    c.register("flagged", flagged)
    quality = work / (day + ".flags.parquet")
    c.execute(
        """copy (with flagged_bars as (
        select trade_date,ts_code,time_idx,datetime, synthetic,
          ts_code in (select ts_code from flagged) as mismatch,
          to_json(struct_pack(open:=open,high:=high,low:=low,close:=close,vol:=vol,amount:=amount))::varchar payload
        from grid where synthetic or ts_code in (select ts_code from flagged))
        select trade_date,ts_code,time_idx,datetime,
        to_json(list_filter([if(synthetic,'no_reported_minute_carry',NULL),
          if(mismatch,'provider_day_mismatch',NULL)],flag -> flag is not null))::varchar quality_flags,
        'sina_1min' as source,payload source_payload_json,sha256(payload) source_payload_sha256 from flagged_bars)
        to ? (format parquet,compression zstd)""",
        [str(quality)],
    )
    stats = _partition_stats(target)
    stats["quality_sidecar_rows"] = c.execute(
        "select count(*) from read_parquet(?)", [str(quality)]
    ).fetchone()[0]
    stats["warning_stocks"] = int(q.source_warning.sum())
    if (
        stats["stock_count"] != len(ref)
        or stats["rows"] != len(ref) * 240
        or stats["invalid_rows"]
        or stats["duplicate_keys"]
        or stats["bars_per_stock_min"] != 240
    ):
        raise ValueError(stats)
    logger.info(
        "Validated {} stocks={} observed={} empty slots={}",
        day,
        len(ref),
        int(q.n.sum()),
        int(240 * len(ref) - q.n.sum()),
    )
    return stats


def publish_one(day, work, stats, ref):
    target = _partition_dir(ONE_MIN_PARQUET_ROOT, day) / "part-000.parquet"
    manifest = _manifest_path(ONE_MIN_PARQUET_ROOT, day)
    target.parent.mkdir(parents=True, exist_ok=True)
    manifest.parent.mkdir(parents=True, exist_ok=True)
    src = work / (day + ".parquet")
    if target.exists() or years.manifest(ONE_MIN_PARQUET_ROOT, day):
        raise FileExistsError(target)
    gaps = work / (day + ".gaps.parquet")
    quality = (
        ONE_MIN_PARQUET_ROOT / "_quality" / ("trade_date=" + day) / "part-000.parquet"
    )
    quality.parent.mkdir(exist_ok=True, parents=True)
    (work / (day + ".flags.parquet")).replace(quality)
    # Keep the normalization keys and daily check with the partition, not the response cache.
    import shutil

    audit = quality.parent.parent.parent / "_provider_audit" / ("trade_date=" + day)
    audit.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(gaps, audit / "empty_slots.parquet")
    shutil.copyfile(work / (day + ".csv"), audit / "daily.csv")
    gaps = audit / "empty_slots.parquet"
    meta = dict(
        quality_sidecar=str(quality),
        quality_sidecar_sha256=hashlib.sha256(quality.read_bytes()).hexdigest(),
        schema_version=SCHEMA_VERSION,
        status="ok",
        trade_date=day,
        data_source="sina_1min",
        source_host="quotes.sina.cn",
        source_file=f"sina://1min/{day}",
        target_file=str(target),
        target_size=src.stat().st_size,
        tdx_stock_count=0,
        tdx_rows=0,
        csv_fallback_rows=0,
        csv_fallback_stock_count=0,
        source_lineage={
            "version": 1,
            "trade_date": day,
            "stock_codes_by_source": {
                "tdx": [],
                "csv": [],
                "unknown": [],
                "sina": sorted(ref.ts_code.tolist()),
            },
        },
        gap_policy="No reported bar: previous observable close and zero volume, never forward price",
        gap_keys=str(gaps),
        gap_sha256=hashlib.sha256(gaps.read_bytes()).hexdigest(),
        validation=str(audit / "daily.csv"),
        imported_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        **stats,
    )
    temp = manifest.with_suffix(".tmp")
    temp.write_text(json.dumps(meta, ensure_ascii=False, indent=2, default=str))
    use_db = years.active(ONE_MIN_PARQUET_ROOT)
    if use_db:
        target = years.publish(ONE_MIN_PARQUET_ROOT, src, meta, replace=False)
        meta["target_file"] = str(target)
        temp.write_text(json.dumps(meta, ensure_ascii=False, indent=2, default=str))
    else:
        os.link(src, target)
    try:
        temp.replace(manifest)
        _record_tdx_partition(
            day,
            target,
            stats,
            source_host=meta["source_host"],
            data_source=meta["data_source"],
            catalog_path=ONE_MIN_CATALOG_PATH,
        )
    except Exception:
        if use_db:
            # The year is already committed. Keep the staging file for catalog recovery.
            raise
        if os.path.samefile(src, target):
            target.unlink()
        if manifest.exists() and manifest.read_text() == json.dumps(
            meta, ensure_ascii=False, indent=2, default=str
        ):
            manifest.unlink()
        raise
    src.unlink()


def aggregate(c, path, gaps, *, stored_day=None):
    if stored_day:
        c.execute("ATTACH '" + str(path).replace("'", "''") + "' AS minute_year (READ_ONLY)")
        relation = "(SELECT * FROM minute_year.one_min WHERE trade_date=?)"
        key = int(stored_day)
    else:
        relation = "read_parquet(?,hive_partitioning=false)"
        key = str(path)
    # Skip explicitly marked grid placeholders when a 15-minute bucket has trades.
    c.execute(
        f"""create or replace temp table derived as
    with x as (select a.*,a.time_idx//15 slot,b.ts_code is null realbar
       from {relation} a left join read_parquet(?) b using(ts_code,datetime)
       where not ends_with(a.ts_code,'.BJ'))
    select ts_code,max(name) as name,trade_date,max(datetime) as datetime,slot::smallint time_idx,
    coalesce(arg_min(open,datetime) filter(realbar),min(open)) as open,
    coalesce(max(high) filter(realbar),max(high)) as high,
    coalesce(min(low) filter(realbar),min(low)) as low,
    arg_max(close,datetime) as close, sum(vol)::double as vol,sum(amount) as amount,max(adj_factor) adj_factor,
    'sina_1min_agg' as source,timezone('UTC',now()) as updated_at
    from x group by ts_code,trade_date,slot order by ts_code,slot""",
        [key, str(gaps)],
    )


def publish_fifteen(day, ref):
    target = _partition_dir(ONE_MIN_PARQUET_ROOT, day) / "part-000.parquet"
    stored = years.manifest(ONE_MIN_PARQUET_ROOT, day)
    if stored:
        target = years.year_path(ONE_MIN_PARQUET_ROOT, int(day[:4]))
    meta = stored or json.loads(_manifest_path(ONE_MIN_PARQUET_ROOT, day).read_text())
    if meta.get("data_source") != "sina_1min":
        raise ValueError("not a backup partition")
    gaps = Path(meta["gap_keys"])
    if hashlib.sha256(gaps.read_bytes()).hexdigest() != meta["gap_sha256"]:
        raise ValueError("gap ledger changed")
    with connect_minute_writer(FIFTEEN_MIN_DB_PATH) as c:
        aggregate(c, target, gaps, stored_day=day if stored else None)
        counts = dict(
            c.execute(
                "select ts_code,count(*) from derived group by ts_code"
            ).fetchall()
        )
        if set(counts) != set(ref.ts_code[~ref.ts_code.str.endswith(".BJ")]) or set(
            counts.values()
        ) != {16}:
            raise ValueError("invalid 15m coverage")
        c.execute("BEGIN")
        try:
            if c.execute(
                "select count(*) from fifteen_min_bars where trade_date=?", [int(day)]
            ).fetchone()[0]:
                raise ValueError("refusing to overwrite existing 15m data")
            c.execute("insert into fifteen_min_bars by name select * from derived")
            c.execute(
                """insert into fifteen_min_days
                select ts_code,trade_date,16,'complete','quotes.sina.cn',max(updated_at) from derived group by 1,2"""
            )
            c.execute(
                """insert into fifteen_min_sync
                select ts_code,min(trade_date),max(trade_date),min(trade_date),max(trade_date),
                16,'downloaded','quotes.sina.cn',max(updated_at),NULL from derived group by ts_code
                on conflict(ts_code) do update set
                covered_end=greatest(fifteen_min_sync.covered_end,excluded.covered_end),
                actual_end=greatest(fifteen_min_sync.actual_end,excluded.actual_end),
                row_count=fifteen_min_sync.row_count+16,status=excluded.status,
                source_host=excluded.source_host,updated_at=excluded.updated_at,error=NULL"""
            )
            record_minute_update(c, "fifteen_minute", day)
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise
    logger.info("Published {} derived 15m stocks={}", day, len(counts))


def healthy(day, period):
    from pytdx.hq import TdxHq_API
    from coreClient.tdx_config import TDX_HISTORY_BAR_IP_POOL, TDX_IP_POOL
    from pytdx.params import TDXParams

    cat = TDXParams.KLINE_TYPE_1MIN if period == 1 else TDXParams.KLINE_TYPE_15MIN
    for host, port in list(dict.fromkeys([*TDX_HISTORY_BAR_IP_POOL, *TDX_IP_POOL[:2]])):
        a = TdxHq_API(raise_exception=True)
        try:
            if not a.connect(host, port, time_out=3):
                continue
            rows = a.get_security_bars(cat, 1, "600519", 0, 800)
            seen = {
                (r["hour"], r["minute"])
                for r in rows
                if f"{r['year']:04}{r['month']:02}{r['day']:02}" == day
                and r["close"] > 0
            }
            if len(seen) == 240 // period and (15, 0) in seen:
                return True
            logger.warning(
                "TDX {} {}m {} returned only {} valid sample times",
                host,
                period,
                day,
                len(seen),
            )
        except Exception as e:
            logger.warning(
                "TDX {} {}m preflight failed: {}",
                host,
                period,
                getattr(e, "original_exception", e),
            )
        finally:
            try:
                a.disconnect()
            except Exception:
                pass
    return False


def backup(end, period):
    cache.mkdir(parents=True, exist_ok=True)
    with open(cache / "update.lock", "a") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        with duckdb.connect(str(ONE_MIN_CATALOG_PATH), read_only=True) as c:
            latest = str(
                c.execute(
                    "select max(trade_date) from one_min_ingest_catalog where status='imported'"
                ).fetchone()[0]
            )
        with duckdb.connect(str(FIFTEEN_MIN_DB_PATH), read_only=True) as c:
            fifteen = str(
                c.execute(
                    "select max(trade_date) from fifteen_min_days where row_count=16"
                ).fetchone()[0]
            )
        start = min(latest, fifteen) if period == 15 else latest
        with history_connect(f"file:{root}/db_cn_basic.db?mode=ro", uri=True) as db:
            dates = [
                str(x[0])
                for x in db.execute(
                    "select cal_date from tbl_cn_tradecal where exchange='SSE' and is_open=1 and cal_date>? and cal_date<=? order by cal_date",
                    (start, end),
                )
            ]
        if not dates:
            logger.info(
                "Backup: already covered to {} (1m {}, 15m {})", end, latest, fifteen
            )
            return 0
        for day in dates:
            daily(day)
        asof = datetime.date.today().strftime("%Y%m%d")
        from coreClient.closed_storage import restore_batch
        # A retry can reuse the captured responses from this exact as-of date.
        restore_batch(cache / asof)
        work = cache / asof / "audit"
        work.mkdir(exist_ok=True, parents=True)
        new = [d for d in dates if d > latest]
        if new:
            codes = universe(new[0], new[-1])
            folder = cache / asof / "sina"
            todo = [v for v in codes if not (folder / (v + ".json.gz")).is_file()]
            if todo:
                result = collect(todo, asof, "sina")
                logger.info("Sina alternate source {}", result)
                if result["ok"] != len(todo):
                    raise RuntimeError(
                        "Incomplete provider response; retry next scheduler run"
                    )
        with duckdb.connect(config={"threads": 4}) as c:
            if new:
                raw(c, folder)
            for day in dates:
                ref = daily(day)
                if day in new:
                    stats = stage(c, day, work)
                    publish_one(day, work, stats, ref)
                    logger.info("Published {} Sina minute {} rows", day, stats["rows"])
                if period == 15 and day > fifteen:
                    publish_fifteen(day, ref)
    return 0


def scheduled(end, period):
    if healthy(end, period):
        return None
    logger.warning(
        "TDX unavailable for {} {}m; using validated Sina OHLCV", end, period
    )
    return backup(end, period)
