"""FSA-110: U.S. Drought Monitor (USDM) ingestion helpers.

Same idea as transforms.py: small functions that the notebook calls, so each
piece can be unit-tested on a laptop with no Databricks and no internet.
The notebook (07_drought_api) only does I/O: call the API, write files, MERGE.
"""

from __future__ import annotations

import json
from datetime import date, timedelta

import requests
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

API_URL = (
    "https://usdmdataservices.unl.edu/api/StateStatistics/"
    "GetDroughtSeverityStatisticsByAreaPercent"
)

# The 8 states in FSA-110 -> the FIPS code the API expects as `aoi`
STATE_FIPS = {
    "CA": "06", "IA": "19", "KS": "20", "MN": "27",
    "ND": "38", "NE": "31", "TX": "48", "VA": "51",
}

BACKFILL_START = date(2026, 10, 1)   # first run with an empty table starts here
OVERLAP_DAYS = 14                    # re-fetch the last 2 weeks on every run
RETRY_STATUS = (408, 429, 500, 502, 503, 504)   # temporary errors only
PCT_COLS = ["none", "d0", "d1", "d2", "d3", "d4"]


# ------------------------------------------------------ 1. which dates to fetch ---

def fetch_window(latest_map_date: date | None, today: date,
                 backfill_start: date = BACKFILL_START,
                 overlap_days: int = OVERLAP_DAYS) -> tuple[date, date]:
    """Start = latest week we already have minus the overlap; empty table = backfill.

    Anchored on what we LOADED, not on today, so a job that was down for weeks
    catches up by itself on its next run.
    """
    if latest_map_date is None:
        return backfill_start, today
    start = max(latest_map_date - timedelta(days=overlap_days), backfill_start)
    return start, today


# -------------------------------------------------------- 2. request parameters ---

def _us_date(d: date) -> str:
    return f"{d.month}/{d.day}/{d.year}"   # the API wants M/D/YYYY, e.g. 10/1/2026


def build_params(fips: str, start: date, end: date) -> dict:
    return {
        "aoi": fips,
        "startdate": _us_date(start),
        "enddate": _us_date(end),
        "statisticsType": "1",   # 1 = traditional = cumulative (d2 means "D2 or worse")
    }


# ----------------------------------------------------- 3. calling the API safely ---

def make_session(total_retries: int = 3, backoff: float = 2.0) -> requests.Session:
    """A session that retries temporary errors with exponential backoff."""
    retry = Retry(
        total=total_retries,
        backoff_factor=backoff,             # waits grow: ~2s, 4s, 8s
        status_forcelist=RETRY_STATUS,      # retry ONLY these codes
        allowed_methods=frozenset({"GET"}), # GET is read-only, so retrying is safe
        raise_on_status=True,               # out of retries -> raise, never silently continue
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"Accept": "application/json"})
    return session


def fetch_state(session: requests.Session, fips: str, start: date, end: date,
                timeout: int = 30) -> str:
    """Return the raw response text for one state. The notebook saves it as is.

    Permanent errors (400, 404 ...) raise right away. An empty list "[]" is fine:
    it only means USDM has published nothing new in that window.
    """
    resp = session.get(API_URL, params=build_params(fips, start, end), timeout=timeout)
    resp.raise_for_status()
    body = resp.text
    if not isinstance(json.loads(body), list):   # contract check: we expect a JSON array
        raise ValueError(f"Unexpected USDM response for aoi={fips}: {body[:200]}")
    return body


# ------------------------------------------------- 4. bronze -> silver transforms ---

def standardize_drought(df: DataFrame) -> DataFrame:
    """Bronze (all strings, API names) -> typed, our naming. No rows dropped here.

    try_cast instead of cast: Databricks runs with ANSI mode on, where a bad
    value makes `cast` FAIL the whole job. try_cast turns it into NULL instead,
    and the DQ rules below send that row to quarantine.
    """
    out = df.select(
        F.upper(F.trim("stateAbbreviation")).alias("state_code"),
        F.expr("try_cast(mapDate AS date)").alias("map_date"),
        F.expr("try_cast(validStart AS date)").alias("valid_start"),
        F.expr("try_cast(validEnd AS date)").alias("valid_end"),
        *[F.expr(f"try_cast(`{c}` AS decimal(5,2))").alias(c) for c in PCT_COLS],
        "_source_file",
        "_ingest_ts",
    )
    return out


def add_drought_dq_flags(df: DataFrame) -> DataFrame:
    """Attach `dq_errors`: the rule names a row breaks (empty array = clean)."""
    pct = [F.col(c) for c in PCT_COLS]
    any_pct_bad = None
    for c in pct:
        bad = c.isNull() | (c < 0) | (c > 100)
        any_pct_bad = bad if any_pct_bad is None else (any_pct_bad | bad)

    none_, d0, d1, d2, d3, d4 = pct
    rules = [
        ("missing_state_code", F.col("state_code").isNull() | (F.col("state_code") == "")),
        ("unknown_state_code", ~F.coalesce(F.col("state_code"), F.lit("")).isin(list(STATE_FIPS))),
        ("missing_map_date", F.col("map_date").isNull()),
        ("pct_out_of_range", any_pct_bad),
        # cumulative data: "no drought" + "D0 or worse" covers the whole state
        ("none_plus_d0_not_100", F.abs(none_ + d0 - 100) > 0.05),
        # cumulative data: each level includes the worse ones, so it can't be smaller
        ("levels_not_cumulative", ~((d0 >= d1) & (d1 >= d2) & (d2 >= d3) & (d3 >= d4))),
    ]
    flags = [F.when(cond, F.lit(name)) for name, cond in rules]
    return df.withColumn("dq_errors", F.filter(F.array(*flags), lambda x: x.isNotNull()))


# ---------------------------------------------------------------- 5. gold ---

def drought_vs_payments(drought: DataFrame, payments: DataFrame,
                        program_code: str = "LFP") -> DataFrame:
    """One row per state + drought week: drought % next to that week's issued payments.

    Step 1 rolls payments UP to the drought grain (state + week) before joining,
    so the final join is one-to-one and nothing gets double counted.
    Step 2 starts FROM drought (LEFT JOIN), so a drought week with no payments
    still shows up, with 0 paid. That is often exactly what an analyst is looking for.
    Step 3 flags coverage: a week is `payments_complete` only if the payment data
    reaches the end of that week. Otherwise a 0 means "no data yet", not "nothing paid".
    """
    weeks = drought.select("state_code", "map_date", "valid_start", "valid_end")

    weekly_paid = (
        payments
        .filter((F.col("program_code") == program_code) & (F.col("payment_status") == "ISSUED"))
        .alias("p")
        .join(weeks.alias("w"),
              (F.col("p.state_code") == F.col("w.state_code"))
              & F.col("p.payment_date").between(F.col("w.valid_start"), F.col("w.valid_end")))
        .groupBy("w.state_code", "w.map_date")
        .agg(F.sum("p.payment_amount").alias("total_paid"),
             F.count("*").alias("payment_count"))
    )

    # How far the payment data reaches (all payments, any program): one row, one value
    coverage = payments.agg(F.max("payment_date").alias("payments_through"))

    return (
        drought.join(weekly_paid, ["state_code", "map_date"], "left")
        .crossJoin(coverage)
        .select(
            "state_code", "map_date", "valid_start", "valid_end",
            F.col("d2").alias("d2_plus_pct"),   # cumulative: d2 already means "D2 or worse"
            F.coalesce("total_paid", F.lit(0).cast("decimal(24,2)")).alias("total_paid"),
            F.coalesce("payment_count", F.lit(0)).alias("payment_count"),
            "payments_through",
            F.coalesce(F.col("valid_end") <= F.col("payments_through"), F.lit(False))
             .alias("payments_complete"),
            F.lit(program_code).alias("program_code"),
        )
    )
