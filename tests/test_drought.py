"""Unit tests for FSA-110 (drought.py). No internet, no Databricks: pytest -q"""

import json
from datetime import date

import pytest
import requests

from fsa_lakehouse import drought as D

TODAY = date(2026, 12, 23)


# ------------------------------------------------------------ fetch_window ---

def test_empty_table_backfills_from_oct_1():
    assert D.fetch_window(None, TODAY) == (date(2026, 10, 1), TODAY)


def test_normal_day_goes_back_14_days_from_latest_week():
    assert D.fetch_window(date(2026, 12, 15), TODAY) == (date(2026, 12, 1), TODAY)


def test_job_down_for_weeks_still_catches_up():
    # latest loaded week is a month old -> window starts from it, not from "today - 14"
    assert D.fetch_window(date(2026, 11, 17), TODAY) == (date(2026, 11, 3), TODAY)


def test_window_never_starts_before_backfill_date():
    assert D.fetch_window(date(2026, 10, 6), TODAY) == (date(2026, 10, 1), TODAY)


def test_defaults_can_be_overridden():
    assert D.fetch_window(date(2026, 12, 15), TODAY, overlap_days=7) == (date(2026, 12, 8), TODAY)


# ------------------------------------------------------------ build_params ---

def test_params_use_api_date_format_and_cumulative_stats():
    p = D.build_params("48", date(2026, 10, 1), date(2026, 12, 22))
    assert p == {"aoi": "48", "startdate": "10/1/2026", "enddate": "12/22/2026",
                 "statisticsType": "1"}


def test_all_8_ticket_states_have_a_fips_code():
    assert set(D.STATE_FIPS) == {"CA", "IA", "KS", "MN", "ND", "NE", "TX", "VA"}


# ------------------------------------------------------------ retry policy ---

def test_retries_only_temporary_errors():
    retry = D.make_session().adapters["https://"].max_retries
    assert set(retry.status_forcelist) == {408, 429, 500, 502, 503, 504}
    for permanent in (400, 401, 403, 404, 422, 501):
        assert permanent not in retry.status_forcelist
    assert retry.total == 3


# ------------------------------------------- fetch_state with a fake API ---

class FakeResponse:
    def __init__(self, status_code, text):
        self.status_code = status_code
        self.text = text

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error")


class FakeSession:
    """Stands in for the real API: records what we asked, returns a canned answer."""

    def __init__(self, response):
        self.response = response
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        return self.response


SAMPLE_ROW = {"mapDate": "2026-12-15T00:00:00", "stateAbbreviation": "TX",
              "none": 40.57, "d0": 59.43, "d1": 35.73, "d2": 11.88, "d3": 4.32, "d4": 1.75,
              "validStart": "2026-12-15T00:00:00", "validEnd": "2026-12-21T23:59:59",
              "statisticFormatID": 1}


def test_fetch_returns_raw_text_and_sends_right_request():
    body = json.dumps([SAMPLE_ROW])
    session = FakeSession(FakeResponse(200, body))
    out = D.fetch_state(session, "48", date(2026, 12, 1), TODAY)
    assert out == body                                   # untouched, ready for landing
    call = session.calls[0]
    assert call["params"]["aoi"] == "48"
    assert call["timeout"] == 30                         # never wait forever


def test_empty_list_is_not_an_error():
    session = FakeSession(FakeResponse(200, "[]"))
    assert D.fetch_state(session, "48", date(2026, 12, 1), TODAY) == "[]"


def test_permanent_error_fails_loudly():
    session = FakeSession(FakeResponse(404, "not found"))
    with pytest.raises(requests.HTTPError):
        D.fetch_state(session, "48", date(2026, 12, 1), TODAY)


def test_unexpected_shape_fails_loudly():
    session = FakeSession(FakeResponse(200, '{"error": "maintenance"}'))
    with pytest.raises(ValueError):
        D.fetch_state(session, "48", date(2026, 12, 1), TODAY)


# --------------------------------------------- silver transforms (Spark) ---

def _bronze_row(**kw):
    row = {k: (str(v) if v is not None else None) for k, v in SAMPLE_ROW.items()}
    row.update({"_source_file": "tx.json", "_ingest_ts": "2026-12-23 10:00:00"})
    row.update(kw)
    return row


def _errors(spark, **kw):
    df = spark.createDataFrame([_bronze_row(**kw)])
    return D.add_drought_dq_flags(D.standardize_drought(df)).first().dq_errors


def test_clean_row_is_typed_and_passes(spark):
    df = spark.createDataFrame([_bronze_row()])
    out = D.add_drought_dq_flags(D.standardize_drought(df)).first()
    assert out.state_code == "TX"
    assert out.map_date == date(2026, 12, 15)
    assert out.valid_end == date(2026, 12, 21)
    assert str(out.d2) == "11.88"
    assert out.dq_errors == []


def test_bad_date_becomes_null_and_is_flagged(spark):
    assert "missing_map_date" in _errors(spark, mapDate="not-a-date")


def test_unknown_state_is_flagged(spark):
    assert "unknown_state_code" in _errors(spark, stateAbbreviation="ZZ")


def test_percent_over_100_is_flagged(spark):
    assert "pct_out_of_range" in _errors(spark, d4="140")


def test_none_plus_d0_must_be_100(spark):
    assert "none_plus_d0_not_100" in _errors(spark, none="30.00")


def test_levels_must_be_cumulative(spark):
    # d3 bigger than d2 is impossible when d2 means "D2 or worse"
    assert "levels_not_cumulative" in _errors(spark, d3="20.00")


# ------------------------------------------------------------------ gold (Spark) ---

def _drought_week(spark, rows):
    # rows: (state, map_date, d2)
    from datetime import timedelta
    return spark.createDataFrame(
        [(s, m, m, m + timedelta(days=6), d2) for s, m, d2 in rows],
        "state_code string, map_date date, valid_start date, valid_end date, d2 decimal(5,2)")


def _payments(spark, rows):
    # rows: (state, program, status, payment_date, amount)
    return spark.createDataFrame(
        rows, "state_code string, program_code string, payment_status string, "
              "payment_date date, payment_amount decimal(14,2)")


def test_gold_rolls_up_lfp_issued_payments_per_week(spark):
    from decimal import Decimal
    drought = _drought_week(spark, [("IA", date(2026, 11, 3), Decimal("12.00"))])
    pays = _payments(spark, [
        ("IA", "LFP", "ISSUED", date(2026, 11, 4), Decimal("1000")),
        ("IA", "LFP", "ISSUED", date(2026, 11, 5), Decimal("2000")),
        ("IA", "LFP", "ISSUED", date(2026, 11, 9), Decimal("500")),    # Monday: still in the week
        ("IA", "PLC", "ISSUED", date(2026, 11, 4), Decimal("9999")),   # other program: excluded
        ("IA", "LFP", "PENDING", date(2026, 11, 4), Decimal("9999")),  # not issued: excluded
        ("IA", "LFP", "ISSUED", date(2026, 11, 10), Decimal("9999")),  # next week: excluded
    ])
    row = D.drought_vs_payments(drought, pays).collect()
    assert len(row) == 1                                   # one row per state + week
    assert row[0].payment_count == 3
    assert row[0].total_paid == Decimal("3500.00")
    assert row[0].d2_plus_pct == Decimal("12.00")


def test_gold_keeps_drought_weeks_with_no_payments(spark):
    from decimal import Decimal
    drought = _drought_week(spark, [("IA", date(2026, 11, 3), Decimal("12.00")),
                                    ("IA", date(2026, 11, 10), Decimal("15.00"))])
    pays = _payments(spark, [("IA", "LFP", "ISSUED", date(2026, 11, 4), Decimal("100"))])
    rows = {r.map_date: r for r in D.drought_vs_payments(drought, pays).collect()}
    assert len(rows) == 2
    assert rows[date(2026, 11, 10)].payment_count == 0
    assert rows[date(2026, 11, 10)].total_paid == Decimal("0")


def test_gold_flags_weeks_the_payment_data_does_not_cover_yet(spark):
    from decimal import Decimal
    drought = _drought_week(spark, [("IA", date(2026, 11, 3), Decimal("12.00")),    # Nov 3-9
                                    ("IA", date(2026, 11, 10), Decimal("15.00"))])  # Nov 10-16
    # payment data reaches Nov 12: first week fully covered, second week only partly
    pays = _payments(spark, [("IA", "LFP", "ISSUED", date(2026, 11, 4), Decimal("100")),
                             ("TX", "PLC", "ISSUED", date(2026, 11, 12), Decimal("100"))])
    rows = {r.map_date: r for r in D.drought_vs_payments(drought, pays).collect()}
    assert rows[date(2026, 11, 3)].payments_complete is True
    assert rows[date(2026, 11, 10)].payments_complete is False   # a 0 here means "no data yet"
    assert rows[date(2026, 11, 10)].payments_through == date(2026, 11, 12)


def test_gold_with_no_payments_at_all_is_never_complete(spark):
    from decimal import Decimal
    drought = _drought_week(spark, [("IA", date(2026, 11, 3), Decimal("12.00"))])
    row = D.drought_vs_payments(drought, _payments(spark, [])).first()
    assert row.payments_complete is False
    assert row.payment_count == 0


def test_gold_never_matches_payments_across_states(spark):
    from decimal import Decimal
    drought = _drought_week(spark, [("IA", date(2026, 11, 3), Decimal("12.00"))])
    pays = _payments(spark, [("TX", "LFP", "ISSUED", date(2026, 11, 4), Decimal("100"))])
    row = D.drought_vs_payments(drought, pays).first()
    assert row.payment_count == 0
