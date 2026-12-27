"""Reconcile the local inventory with legacy audit results and accepted relay partitions."""
import argparse
from collections import Counter
import csv
import json
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile

ROOT = Path(__file__).resolve().parents[2]
if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))

from coreClient.relay_inventory import get_relay_inventory
from offlineDataManager.scripts.service.relay_sync import eligibility, plan, replay
from offlineDataManager.scripts.service.relay_sync.remaining_specs import SPECS
from offlineDataManager.scripts.service.relay_sync.store import now

CONTROL = ROOT / ".runtime/relay_control"


def classify(api, legacy, registered):
    if api in legacy:
        return "原库及补采" if api in replay.RULES else "原库核查"
    if api in eligibility.CHECKS:
        return "业务报错复核"
    if api == "tick_l2":
        return "历史权限受限"
    if api in {"p_delete", "p_get", "p_list", "p_save", "pro_bar"}:
        return "个人操作或工具"
    if api.startswith("rt_") or api in {"l2_entrust", "order_book"}:
        return "实时"
    if api not in registered:
        return "待分类"
    if (api in plan.SNAP or (api in SPECS and SPECS[api].kind == "snapshot")
            or (api in replay.RULES and not replay.RULES[api][1])):
        return "快照或事件集合"
    return "历史补采"


def records(source, inventory, legacy, checks):
    stamp = now()
    gaps = replay.gaps_from_audit(legacy)
    status = {"published": "已有发布", "unpublished": "尝试未发布",
              "unavailable": "目录不可用", "unattempted": "尚未尝试"}
    for item in source:
        name = item["接口"]
        group = classify(name, legacy, inventory)
        relay = inventory.get(name, {})
        original = legacy.get(name, {})
        state = checks.get(name, {}).get("state", "")
        yield {
            "统计时间": stamp, "接口": name, "名称": item["名称"], "处理方式": group,
            "初测结果": item["HTTP抽样"], "重测结果": state,
            "原库行数": original.get("rows", ""), "原库首日": original.get("first", ""),
            "原库末日": original.get("last", ""),
            "原库待核日期数含分组和异常候选": len(gaps[name]) if name in gaps else "",
            "中转分区状态": status.get(relay.get("status"), ""),
            "分区键": relay.get("partition_scope", ""),
            "中转首分区": relay.get("first_date", ""), "中转末分区": relay.get("last_date", ""),
            "已发布分区或窗口": relay.get("published_partitions", ""),
            "中转已发布行数": relay.get("published_rows", ""),
            "无事件分区": relay.get("no_event_partitions", ""),
            "异常分区": relay.get("error_partitions", ""),
            "最近状态": relay.get("latest_state", ""),
            "范围说明": relay.get("coverage_note", ""),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--output", type=Path, default=CONTROL / "history_inventory.csv")
    args = parser.parse_args()
    if args.inventory.resolve() == args.output.resolve() or args.output.suffix.lower() != ".csv":
        parser.error("choose a separate .csv output")
    with args.inventory.open(encoding="utf-8-sig", newline="") as f:
        raw = list(csv.DictReader(f))
    if not raw or len({r["接口"] for r in raw}) != len(raw):
        parser.error("inventory must contain unique API names")
    frame = get_relay_inventory().set_index("api").astype(object)
    data = frame.where(frame.notna(), "").to_dict("index")
    legacy = json.loads((CONTROL / "legacy_coverage.json").read_text())["apis"]
    path = CONTROL / "eligibility.json"
    checks = json.loads(path.read_text()) if path.exists() else {}
    rows = list(records(raw, data, legacy, checks))
    with NamedTemporaryFile(mode="w", newline="", encoding="utf-8-sig", dir=args.output.parent, delete=False) as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    Path(f.name).replace(args.output)
    print(len(rows), Counter(r["处理方式"] for r in rows), Counter(r["中转分区状态"] for r in rows))


if __name__ == "__main__":
    main()
