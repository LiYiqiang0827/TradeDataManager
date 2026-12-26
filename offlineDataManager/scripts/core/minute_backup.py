"""Alternate unadjusted bars. Immutable provider responses outside of published partitions."""

import gzip, json, os, time, threading, sqlite3, logging
from coreClient.history_sqlite import connect as history_connect
from pathlib import Path
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
import requests

root = (
    Path(os.getenv("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase"))
    / "offline"
)
cache = root / "oneMinute" / "provider_cache"
local = threading.local()


def session():
    if not hasattr(local, "http"):
        local.http = requests.Session()
        local.http.trust_env = False
    return local.http


def fetch(code, asof, provider="sina"):
    dest = cache / asof / provider / (code + ".json.gz")
    if dest.exists():
        with gzip.open(dest, "rt") as f:
            return json.load(f)
    sym, market = code.split(".")
    if provider != "sina":
        raise ValueError(provider)
    url = "https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20data=/CN_MarketDataService.getKLineData"
    params = dict(symbol=market.lower() + sym, scale=1, ma="no", datalen=1200)
    r = session().get(url, params=params, timeout=(4, 10))
    r.raise_for_status()
    a = json.loads(r.text.split("=(", 1)[1].split(");")[0])
    if not a or not isinstance(a, list):
        raise ValueError("empty")
    dest.parent.mkdir(exist_ok=True, parents=True)
    tmp = dest.with_suffix(".tmp." + str(os.getpid()))
    with gzip.open(tmp, "wt", compresslevel=2) as f:
        json.dump(a, f, separators=(",", ":"))
    tmp.replace(dest)
    return a


def universe(lo, hi):
    with history_connect(f"file:{root}/db_cn_basic.db?mode=ro", uri=True) as conn:
        return [
            r[0]
            for r in conn.execute(
                "select distinct ts_code from tbl_cn_day where trade_date between ? and ? order by ts_code",
                (lo, hi),
            )
        ]


def collect(codes, asof, provider):
    def job(code):
        try:
            fetch(code, asof, provider)
            return "ok"
        except Exception as e:
            return type(e).__name__
        finally:
            time.sleep(0.16)

    stats = Counter()
    with ThreadPoolExecutor(4) as pool:
        for offset in range(0, len(codes), 100):
            batch = Counter(pool.map(job, codes[offset : offset + 100]))
            stats.update(batch)
            print(datetime.now(), provider, offset, stats, flush=True)
            if batch["HTTPError"] >= 5 or (
                sum(batch.values()) >= 20 and not batch["ok"]
            ):
                break
    return stats


def confirm(code, asof):
    dest = cache / asof / "tencent" / (code + ".json.gz")
    if dest.is_file():
        with gzip.open(dest, "rt") as f:
            return json.load(f)
    sym, market = code.split(".")
    k = market.lower() + sym
    r = session().get(
        "https://web.ifzq.gtimg.cn/appstock/app/day/query",
        params={"code": k},
        timeout=(4, 9),
    )
    r.raise_for_status()
    src = r.json()["data"][k]["data"]
    out = {}
    for item in src:
        for text in item["data"]:
            timekey, price, qty, *more = text.split()
            if timekey == "1500":
                out[item["date"]] = [
                    float(price),
                    float(qty) * 100,
                    float(more[0]) if more else None,
                ]
    if not out:
        raise ValueError("no closing prints")
    dest.parent.mkdir(exist_ok=True, parents=True)
    tmp = dest.with_suffix(".tmp." + str(os.getpid()))
    with gzip.open(tmp, "wt") as f:
        json.dump(out, f)
    tmp.replace(dest)
    return out


def crosscheck(codes, asof):
    def job(code):
        was_cached = (cache / asof / "tencent" / (code + ".json.gz")).is_file()
        try:
            return code, confirm(code, asof)
        except Exception as e:
            logging.warning("%s independent close check: %s", code, type(e).__name__)
            return code, {}
        finally:
            if not was_cached:
                time.sleep(0.2)

    with ThreadPoolExecutor(3) as pool:
        return dict(pool.map(job, codes))
