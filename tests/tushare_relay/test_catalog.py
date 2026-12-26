"""Catalog contract checks, offline and independent of the HTTP client."""

import csv
import json
import unittest
from collections import Counter
from pathlib import Path


BASE = Path(__file__).resolve().parents[2] / 'offlineDataManager/scripts/service'
CAT = json.loads((BASE / "relay_sync/catalog.json").read_text(encoding="utf-8"))
TIERS = {"首批": 39, "二期": 91, "按需": 126}
REQUIRED = {
    "trade_date": {"trade_date"},
    "ann_date": {"ann_date"},
    "snapshot": set(),
    "month": {"m"},
    "quarter": {"q"},
    "period": {"period"},
    "range": {"start_date", "end_date"},
    "manual": set(),
}


class TestCatalog(unittest.TestCase):
    def test_coverage(self):
        self.assertEqual(Counter(d["tier"] for d in CAT.values()), TIERS)
        self.assertEqual(sum(not d["doc"] for d in CAT.values()), 20)
        self.assertGreaterEqual(sum(len(d["columns"]) for d in CAT.values()), 4403)
        for api, d in CAT.items():
            with self.subTest(api=api):
                self.assertRegex(api, r"^[a-z0-9_]+$")
                for label in ("group", "note", "title"):
                    self.assertRegex(d[label], "[一-龥]")
                if d["doc"]:
                    self.assertRegex(d["doc"], r"^https://tushare\.pro/document/2\?doc_id=\d+$")
                else:
                    self.assertEqual(d["mode"], "manual")
                    self.assertIn("MCP", d["note"])
                self.assertTrue(1 <= d["rpm"] <= 10)
                self.assertTrue(1 <= d["page"] <= 1000)
                self.assertTrue(d["key"])
                self.assertTrue(set(d["key"]) <= d["columns"].keys())
                self.assertTrue(REQUIRED[d["mode"]] <= d["params"].keys())
                for part in ("params", "columns"):
                    for name, label in d[part].items():
                        self.assertRegex(name, r"^[a-zA-Z0-9_]+$")
                        self.assertRegex(label, "[一-龥]")
                        self.assertNotRegex(
                            label, r"\d{5,}|https?://|[<>]tr[<>]|e\.g\.|示例|见下表|下方列表"
                        )
                        self.assertLessEqual(len(label), 180)

    def test_samples_if_inventory_available(self):
        inventory = BASE.parent / "Tushare接口盘点/接口明细.csv"
        if not inventory.exists():
            self.skipTest("Standalone install without source inventory")
        with inventory.open(encoding="utf-8-sig", newline="") as f:
            rows = {r["接口"]: r for r in csv.DictReader(f) if r["建议"] in TIERS}
        self.assertEqual(rows.keys(), CAT.keys())
        for api, row in rows.items():
            with self.subTest(api=api):
                d = CAT[api]
                args = set(json.loads(row["请求参数"])) - {"offset", "limit", "fields"}
                self.assertTrue(args <= d["params"].keys())
                self.assertTrue(set(row["样本字段前30列"].split(", ")) <= d["columns"].keys())
                self.assertEqual(d["tier"], row["建议"])
                self.assertEqual(d["doc"], row["官方文档"])
                if args & {"symbol", "ts_code", "exchange", "freq", "idx_type", "type", "market"}:
                    self.assertEqual(d["mode"], "manual")

    def test_manual_boundaries(self):
        for api, d in CAT.items():
            if (
                api.startswith("rt_")
                or api.endswith("_mins")
                or api
                in {
                    "stock_hsgt",
                    "dc_index",
                    "ths_index",
                    "bc_bestotcqt",
                    "bc_otcqt",
                    "index_member_all",
                    "yc_cb",
                    "stk_auction_tick",
                    "fund_portfolio",
                    "income",
                    "balancesheet",
                    "cashflow",
                    "fina_indicator",
                    "broker_recommend",
                }
            ):
                self.assertEqual(d["mode"], "manual", api)
            if api.endswith("_vip"):
                self.assertEqual(d["mode"], "period", api)
                self.assertEqual(d["columns"], CAT[api.removesuffix("_vip")]["columns"])

    def test_caps_units_and_full_tables(self):
        for cap, names in {
            100: "eco_cal fina_indicator fina_indicator_vip fina_mainbz fina_mainbz_vip opt_mkt_m opt_undl sge_basic",
            200: "hk_fina_indicator us_fina_indicator",
            300: "us_bp us_hs us_job_offers us_pce us_pmi us_ppi us_rs us_unemployment fund_aum_type_kofia fund_sales_kofia moneyflow_hsgt",
            400: "stk_surv",
            500: "mkt_idx_bmk npr",
        }.items():
            for api in names.split():
                self.assertLessEqual(CAT[api]["page"], cap, api)
        self.assertIn("千元", CAT["fund_daily"]["columns"]["amount"])
        self.assertIn("万亿元", CAT["sf_month"]["columns"]["stk_endval"])
        self.assertIn("万元", CAT["etf_share_size"]["columns"]["total_size"])
        self.assertIn("symbol", CAT["fund_portfolio"]["columns"])
        self.assertIn("industry_name", CAT["index_classify"]["columns"])
        self.assertIn("vwap", CAT["stk_auction_c"]["columns"])
        self.assertIn("update_flag", CAT["fina_indicator_vip"]["columns"])
        self.assertIn("后复权", CAT["stk_factor_pro"]["columns"]["rsi_hfq_24"])
        self.assertGreaterEqual(len(CAT["balancesheet_vip"]["columns"]), 158)


if __name__ == "__main__":
    unittest.main()
