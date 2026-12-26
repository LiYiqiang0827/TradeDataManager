from offlineDataManager.scripts.service.relay_sync.remaining_specs import APIS, SPECS, Spec


def test_remaining_spec_inventory_and_shape():
    assert len(APIS) == 134
    assert len(set(APIS)) == 134
    assert set(SPECS) == set(APIS)
    assert not ({"etf_mins", "stk_mins"} & set(SPECS))
    for spec in SPECS.values():
        assert isinstance(spec, Spec)
        assert spec.kind in {"daily_date", "date_range", "report_period", "monthly", "weekly", "annual", "symbol_date", "snapshot", "manual_review", "realtime_no_history"}
        assert spec.calendar in {"SSE", "natural", "snapshot", "other"}
        assert isinstance(spec.params, dict)
        assert spec.reason


def test_realtime_and_snapshot_are_not_historical_date_jobs():
    realtime = {api for api, spec in SPECS.items() if spec.kind == "realtime_no_history"}
    assert len(realtime) == 9
    assert all(SPECS[api].params["ts_code"] == "{code}" for api in realtime)
    assert {api for api, spec in SPECS.items() if spec.kind == "snapshot"} >= {"mkt_idx_bmk", "opt_basic", "opt_undl"}


def test_manual_minute_apis_keep_history_window_and_frequency():
    for api in ("opt_mins", "ft_mins", "hk_mins"):
        spec = SPECS[api]
        assert spec.kind in {"symbol_date", "date_range", "manual_review"}
        assert "freq" in spec.params or "start_date" in spec.params
