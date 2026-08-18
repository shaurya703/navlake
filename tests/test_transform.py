"""Unit tests for the Spark transform.

These test the transformations, not Spark. Each one writes a tiny payload to a
temp directory, runs the real production function over it, and asserts on the
result -- so a change to the schema or the dedupe rule fails here rather than in
a nightly run.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from jobs.spark_transform import build_dim_scheme, build_fact_nav, read_raw


def _payload(code: int, name: str, rows: list[tuple[str, str]], house="Test AMC"):
    return {
        "meta": {
            "fund_house": house,
            "scheme_type": "Open Ended Schemes",
            "scheme_category": "Equity Scheme - Large Cap Fund",
            "scheme_code": code,
            "scheme_name": name,
            "isin_growth": f"INF{code}",
            "isin_div_reinvestment": None,
        },
        "data": [{"date": d, "nav": n} for d, n in rows],
        "status": "SUCCESS",
    }


@pytest.fixture
def raw_dir(tmp_path: Path) -> Path:
    d = tmp_path / "raw"
    d.mkdir()
    (d / "1.json").write_text(json.dumps(_payload(
        1, "Test Fund - Direct Plan - Growth",
        [("01-01-2020", "10.5"), ("02-01-2020", "10.75"), ("03-01-2020", "11.0")],
    )))
    (d / "2.json").write_text(json.dumps(_payload(
        2, "Test Fund - Regular Plan - Growth",
        [
            ("01-01-2020", "10.5"),
            ("02-01-2020", "0"),          # non-positive NAV  -> rejected
            ("03-01-2020", "not-a-nav"),  # unparseable NAV   -> rejected
            ("32-13-2020", "9.9"),        # impossible date   -> rejected
            ("03-01-2020", "10.6"),       # valid, and the only survivor for 03-01
            ("04-01-2020", "12.0"),       # a genuine duplicate pair: both valid,
            ("04-01-2020", "12.5"),       # so the dedupe rule has to choose
        ],
    )))
    return d


def test_fact_nav_rejects_bad_rows_and_counts_them(spark, raw_dir):
    fact, metrics = build_fact_nav(read_raw(spark, str(raw_dir)))

    assert metrics["observations_read"] == 10
    # Three rows are unusable: zero NAV, unparseable NAV, impossible date.
    assert metrics["observations_rejected"] == 3
    assert metrics["reject_rate_pct"] == pytest.approx(30.0, abs=0.01)
    # 7 valid rows survive, and scheme 2's duplicated 04-01 collapses to one.
    assert fact.count() == 6


def test_fact_nav_is_unique_by_scheme_and_date(spark, raw_dir):
    fact, _ = build_fact_nav(read_raw(spark, str(raw_dir)))
    total = fact.count()
    distinct = fact.select("scheme_code", "nav_date").distinct().count()
    assert total == distinct, "fact_nav must be unique on (scheme_code, nav_date)"


def test_dedupe_keeps_the_higher_nav_deterministically(spark, raw_dir):
    """Scheme 2 reports 04-01-2020 twice, as 12.0 and 12.5, both valid.

    Which one wins matters less than the fact that it is deterministic: a
    nondeterministic dedupe makes every downstream number irreproducible, and the
    failure is invisible because each individual run looks fine.
    """
    fact, _ = build_fact_nav(read_raw(spark, str(raw_dir)))
    rows = (
        fact.where("scheme_code = 2 and nav_date = date '2020-01-04'")
        .select("nav").collect()
    )
    assert len(rows) == 1
    assert float(rows[0]["nav"]) == pytest.approx(12.5)


def test_unparseable_nav_is_rejected_not_fatal(spark, raw_dir):
    """The row with 'not-a-nav' must disappear, not take the job down.

    Spark 4 runs ANSI mode by default, where a plain cast() raises on malformed
    input. This asserts the try_cast path, because the alternative is a nightly
    run that dies the first time the upstream scrape emits a bad number.
    """
    fact, metrics = build_fact_nav(read_raw(spark, str(raw_dir)))
    assert metrics["observations_rejected"] == 3
    survivors = fact.where("scheme_code = 2 and nav_date = date '2020-01-03'").collect()
    assert len(survivors) == 1
    assert float(survivors[0]["nav"]) == pytest.approx(10.6)


def test_dates_parse_as_day_first(spark, raw_dir):
    """AMFI publishes dd-MM-yyyy. Reading it as MM-dd-yyyy silently produces
    plausible wrong dates for the first twelve days of every month, which is the
    worst kind of bug: invisible and pervasive."""
    fact, _ = build_fact_nav(read_raw(spark, str(raw_dir)))
    dates = sorted(str(r["nav_date"]) for r in fact.select("nav_date").distinct().collect())
    assert dates == ["2020-01-01", "2020-01-02", "2020-01-03", "2020-01-04"]


def test_nav_year_partition_matches_the_date(spark, raw_dir):
    fact, _ = build_fact_nav(read_raw(spark, str(raw_dir)))
    mismatched = fact.where("nav_year <> year(nav_date)").count()
    assert mismatched == 0


def test_dim_scheme_is_one_row_per_scheme(spark, raw_dir):
    dim = build_dim_scheme(read_raw(spark, str(raw_dir)))
    assert dim.count() == 2
    assert dim.select("scheme_code").distinct().count() == 2
    names = {r["scheme_code"]: r["scheme_name"] for r in dim.collect()}
    assert names[1] == "Test Fund - Direct Plan - Growth"


def test_empty_input_produces_no_rows_rather_than_crashing(spark, tmp_path):
    """An empty ingest partition should yield an empty table; main() turns that
    into a non-zero exit, which is the orchestrator's signal to fail the run."""
    empty = tmp_path / "empty"
    empty.mkdir()
    (empty / "placeholder.json").write_text(json.dumps(
        {"meta": None, "data": [], "status": "SUCCESS"}))
    fact, metrics = build_fact_nav(read_raw(spark, str(empty)))
    assert fact.count() == 0
    assert metrics["observations_read"] == 0
