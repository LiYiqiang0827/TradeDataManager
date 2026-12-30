"""Concurrent independent historical dates, with one verified SQLite publisher."""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, closing
from threading import Event

from . import history_batch
from .history_lanes import checkpoint
from .store import EXACT_DISCLOSURES, encode, fetch_partition, now
from .transport import RelayError


WORKERS = 24
WINDOW = 256
# Independent single-date requests only. Large joins, dependent constituents,
# calendar checks, multi-date ranges and version repairs keep their own planners.
INDEPENDENT = frozenset("""
    bak_basic stk_premarket st bond_blk bond_blk_detail cb_call cb_daily cb_issue
    ci_daily daily_info dc_daily dc_index dividend disclosure_date etf_bs_sh_detail
    etf_bs_sz_detail etf_limit etf_share_size express_vip forecast_vip fund_adj
    fund_daily fund_div fut_daily fut_mapping fx_daily fx_midrate hibor hm_detail
    idx_anns index_global irm_qa_sh irm_qa_sz limit_cpt_list margin_mkt_d margin_secs
    moneyflow_cnt_ths moneyflow_dc moneyflow_ind_dc moneyflow_ind_ths moneyflow_mkt_dc
    moneyflow_ths pledge_detail repo_daily repurchase sge_daily share_float shibor_quote
    stk_alert stk_high_shock stk_holdernumber stk_holdertrade stk_seasoned stk_shock
    stk_surv stock_hsgt sw_daily sz_daily_info tdx_daily tdx_index ths_daily
    top10_floatholders top10_holders ts_daily ts_index us_tbr us_tltr us_trltr us_trycr
    us_tycr vix_index yc_cb
""".split())


class PendingPartition:
    """Stage a validated day and any original duplicate evidence without writing."""
    def __init__(self, job):
        self.job = job
        self.result = None
        self.original = None

    def published(self, job):
        # Coordinator checks that the head is absent both before and after I/O.
        if job.id != self.job.id:
            raise RelayError("scope_date")
        return None

    def _stage(self, job, action, args):
        if self.result is not None or job.id != self.job.id:
            raise RelayError("scope_date")
        self.result = (action, args)

    def save(self, job, columns, rows, pages):
        # Keep raw evidence alongside a verified snapshot or exact duplicate repair.
        if self.result and self.result[0] == "isolate" and job.id == self.job.id:
            original_fields, raw, original_pages, reason = self.result[1]
            if reason == "duplicate" and columns == original_fields:
                verified = (job.name in {"stk_holdernumber", "top10_holders", "top10_floatholders"}
                            and pages > original_pages)
                if job.name in EXACT_DISCLOSURES and pages == original_pages == 1:
                    distinct = set(map(encode, raw))
                    verified = len(rows) == len(distinct) < len(raw) and set(map(encode, rows)) == distinct
                if verified:
                    self.original = self.result[1]
                    self.result = None
        self._stage(job, "save", (columns, rows, pages))

    def record(self, job, state, *, pages):
        self._stage(job, "record", (state, 0, pages))

    def isolate(self, job, columns, rows, pages, reason):
        self._stage(job, "isolate", (columns, rows, pages, reason))

    def commit(self, store):
        if not self.result:
            raise RelayError("missing_result")
        if self.original is not None:
            store.isolate(self.job, *self.original)
        action, args = self.result
        return getattr(store, action)(self.job, *args)


class Reader:
    def __init__(self, client, guard, cancelled):
        self.client = client
        self.fast_history = True
        self.guard = guard
        self.cancelled = cancelled
        self.pages = 0
        client.before_reserve = self.check

    def check(self):
        if self.cancelled.is_set():
            raise RelayError("deferred")
        self.guard.check()

    def fetch(self, *args, **kwargs):
        self.pages += 1
        return self.client.fetch(*args, **kwargs)

    def download(self, req, meta):
        self.pages = 0
        pending = PendingPartition(req.job)
        if req.kind == "history_range" and req.job.name == "stk_premarket":
            try:
                history_batch.execute(pending, self, req, meta)
                return pending
            except RelayError as exc:
                if exc.kind not in {"invalid", "incomplete_range", "oversize", "schema"}:
                    raise
        fetch_partition(pending, self, req.job, meta, review_empty=req.kind == "empty_review")
        return pending


def run(store, client, guard, jobs, meta, needed, report):
    """Drain a window before the next API. Only coordinator ever touches the store."""
    name = jobs[0].job.name
    if (name not in INDEPENDENT or len({r.job.id for r in jobs}) != len(jobs)
            or any(r.job.name != name or r.dates != (r.job.day,) for r in jobs)):
        raise RelayError("invalid_window")
    stop = Event()
    width = min(WORKERS, getattr(report, "capacity", WORKERS), len(jobs))
    report.update(workers=width, batch_start=jobs[-1].job.day, batch_size=len(jobs),
                  at=now(), active=list(jobs[0].job.id), pages=0, inflight=0)
    path = guard.control / "history.json"
    checkpoint(path, report)
    queue = iter(jobs)
    pending = {}
    failure = None
    rejected_days = 0
    with ExitStack() as stack:
        readers = [Reader(stack.enter_context(closing(client.history_worker())), guard, stop)
                   for _ in range(width)]
        pool = stack.enter_context(ThreadPoolExecutor(width, thread_name_prefix="tdm-history"))
        try:
            while True:
                while readers and not stop.is_set():
                    req = next(queue, None)
                    if not req:
                        break
                    guard.check()
                    if not needed(store.db, req):
                        continue
                    reader = readers.pop()
                    pending[pool.submit(reader.download, req, meta)] = (req, reader)
                if not pending:
                    break
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    req, reader = pending.pop(future)
                    readers.append(reader)
                    job = req.job
                    try:
                        staged = future.result()
                    except RelayError as exc:
                        state = exc.kind
                        if state in {"rate", "budget", "state", "deferred", "archive_offline", "low_disk"}:
                            if not failure or state != "deferred":
                                failure = state
                            stop.set()
                            continue
                        store.record(job, state, pages=reader.pages)
                    else:
                        guard.check()
                        if not needed(store.db, req):
                            continue
                        state = staged.commit(store)
                    report["outcomes"][state] += 1
                    report.update(at=now(), last=[*job.id, state], pages=reader.pages)
                    # These are complete, isolated one-day responses. The
                    # checkpoint excludes that date from subsequent plans.
                    # Stop on a sustained run of bad responses or any other fault.
                    isolated = (state == "quarantine_duplicate" and name in {
                        "pledge_detail", "repurchase", "stk_holdertrade",
                        "stk_holdernumber", "top10_holders", "top10_floatholders"})
                    rejected_days = rejected_days + 1 if isolated else 0
                    if state not in {"ok", "no_event", "empty"} and not (isolated and rejected_days < 8):
                        report["blocked"][name] = state
                        failure = failure or state
                        stop.set()
                report.update(inflight=len(pending),
                              active=list(next(iter(pending.values()))[0].job.id) if pending else None)
                checkpoint(path, report)
        finally:
            stop.set()
    report.update(active=None, inflight=0)
    return failure
