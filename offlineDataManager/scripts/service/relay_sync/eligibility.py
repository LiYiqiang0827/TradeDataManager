"""One-off, resumable eligibility recheck. Never promote a sample to a published partition."""
from contextlib import closing
import fcntl
import json
import os
from pathlib import Path
import time

from .auction import BASE, credentials, save_json
from .history import HistoryGuard
from .store import now
from .transport import Client, RelayError, SUPPLEMENT_CAP, SUPPLEMENT_RPM

CHECKS = {
    "fund_sales_vol": dict(year="2020", quarter="1"),
    "concept": dict(src="ts"),
    "fgn_hold": dict(trade_date="20230601"),
    "margin_target": dict(is_new="Y"),
    "stk_account_old": dict(start_date="20150101", end_date="20151231"),
    "tender_offer": dict(trade_date="20230601"),
    "ncov_global": dict(publish_date="20200331"),
    "ncov_num": dict(ann_date="20200220"),
    "sw_mins": dict(ts_code="801010.SI", freq="1min", start_date="2026-12-18 09:30:00",
                    end_date="2026-12-18 10:00:00"),
    "ft_tick": dict(symbol="IF2701.CFX", start_date="2026-12-18 09:30:00", end_date="2026-12-18 09:31:00"),
    "us_fut_cot_tff": dict(pub_date="20241101"),
    "bo_cinema": dict(date="20191001"),
    "bo_daily": dict(date="20191001"),
    "bo_monthly": dict(date="201910"),
    "bo_weekly": dict(date="20191007"),
    "film_record": dict(start_date="20190101", end_date="20191231"),
    "teleplay_record": dict(start_date="20190101", end_date="20191231"),
    "tmt_twincome": dict(item="8", date="201910"),
    "tmt_twincomedetail": dict(item="8", date="201910"),
    "ggt_monthly": dict(month="202106"),
    **{n: dict(trade_date="20261217") for n in (
        "cls_index", "cls_market_shock", "cls_member", "cls_stock_shock",
        "jygs_stock_shock", "kpl_member", "stock_mx", "stock_vx")},
}


def recheck(client, guard, output):
    progress = json.loads(output.read_text()) if output.exists() else {}
    for api, params in CHECKS.items():
        if progress.get(api, {}).get("state") in {"invalid", "permission", "sample", "empty"}:
            continue
        guard.check()
        try:
            fields, rows, _ = client.fetch(api, dict(params, limit=1), rpm=1)
            result = dict(state="sample" if rows else "empty", fields=fields, n=len(rows))
        except RelayError as exc:
            if exc.kind not in {"invalid", "permission"}:
                raise
            result = dict(state=exc.kind)
        progress[api] = dict(result, at=now())
        save_json(output, progress)
        guard.next_slot = time.monotonic() + 120 / SUPPLEMENT_RPM
        print(api, result["state"], flush=True)


def main():
    os.umask(0o077)
    control = BASE / ".runtime/relay_control"
    root = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase")) / "offline/tushare_relay"
    with (control / "eligibility.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with closing(Client(
            credentials(control.parent / "relay.url"), credentials(control.parent / "relay.token"),
            control, supplement=True, rpm=SUPPLEMENT_RPM, daily_cap=SUPPLEMENT_CAP,
        )) as client:
            guard = HistoryGuard(client, root, control, time.monotonic()+1800, {})
            client.before_reserve = guard.before_reserve
            recheck(client, guard, control / "eligibility.json")


if __name__ == "__main__":
    main()
