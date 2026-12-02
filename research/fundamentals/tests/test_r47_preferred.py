"""
Synthetic tests for Р4-7 in build_panel (ПНЛ15, 02.12.2026): a net-income period the
series lacks after Р4-2 is the basic-EPS numerator (after preferred) plus the preferred
dividends of the same filing and period, proven from both sides like Р4-2. No cache needed.

    python -m pytest research/fundamentals/tests/test_r47_preferred.py -q
"""

from __future__ import annotations

import calendar
import sys
from datetime import date, timedelta
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[3]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from research.fundamentals import build_panel as bp  # noqa: E402

AVAIL = "NetIncomeLossAvailableToCommonStockholdersBasic"
PREF = "PreferredStockDividendsIncomeStatementImpact"
GAP = ((2020, 1), (2020, 2), (2020, 3), (2020, 4))


def _q(y: int, n: int, val: float) -> dict:
    """A 3-month 10-Q fact for calendar quarter n of year y; one filing per quarter."""
    m0, m1 = 3 * (n - 1) + 1, 3 * n
    start, end = date(y, m0, 1).isoformat(), date(y, m1, calendar.monthrange(y, m1)[1]).isoformat()
    filed = (date.fromisoformat(end) + timedelta(days=40)).isoformat()
    return {"start": start, "end": end, "val": val, "filed": filed,
            "accn": f"q{y}{n}", "form": "10-Q", "fy": y, "fp": f"Q{n}"}


def _ni(y: int, n: int) -> float:
    return 2000.0 + 40 * (y - 2019) + 10 * n


def _pref(y: int, n: int) -> float:
    return 100.0            # about 5% of net income: the tag alone fails Р4-2 (0.5%)


def _case(pref=_pref, pref_tag=PREF, skip=GAP, years=(2019, 2020, 2021)):
    """NetIncomeLoss without `skip`; the after-preferred tag and the preferred dividends
    on every quarter, from the same filing. Returns (records, admitted)."""
    usd = {
        bp._NI_TAG: [_q(y, n, _ni(y, n)) for y in years for n in (1, 2, 3, 4) if (y, n) not in skip],
        AVAIL: [_q(y, n, _ni(y, n) - _pref(y, n)) for y in years for n in (1, 2, 3, 4)],
    }
    if pref_tag:
        usd[pref_tag] = [_q(y, n, pref(y, n)) for y in years for n in (1, 2, 3, 4)]
    facts = {"us-gaap": {t: {"units": {"USD": recs}} for t, recs in usd.items()}}
    chain, _ = bp._extract_net_income(facts)
    return bp._continue_with_fallbacks(facts, "net_income", chain)


def _r47(out):
    return [r for r in out if r.get("_rule") == "Р4-7"]


def test_r47_fills_the_gap_when_both_sides_agree():
    out, admitted = _case()
    filled = _r47(out)
    assert sorted(r["end"][:7] for r in filled) == ["2020-03", "2020-06", "2020-09", "2020-12"]
    assert all(r["val"] == _ni(2020, int(r["fp"][1])) for r in filled)
    assert {r["_tag"] for r in filled} == {f"{AVAIL}+{PREF}"}
    assert admitted == [f"{AVAIL}+{PREF}"]
    # the tag alone is not proven: no Р4-2 rows
    assert not [r for r in out if str(r.get("_rule", "")).startswith("Р4-2")]


def test_r47_refused_when_one_side_differs_over_the_tolerance():
    # before the gap the preferred figure is off by about 1.5% of net income (2019: 100 -> 130)
    out, admitted = _case(pref=lambda y, n: 130.0 if y == 2019 else 100.0)
    assert _r47(out) == [] and admitted == []


def test_r47_refused_without_a_preferred_dividend_tag():
    out, admitted = _case(pref_tag=None)
    assert _r47(out) == [] and admitted == []


def test_r47_other_preferred_tag_in_the_list_also_works():
    out, _ = _case(pref_tag="PreferredStockDividends")
    assert len(_r47(out)) == 4


def test_r47_does_not_touch_existing_records():
    out, _ = _case()
    kept = [r for r in out if "_rule" not in r]
    assert len(kept) == 8
    assert all(r["val"] == _ni(r["fy"], int(r["fp"][1])) for r in kept)
    assert not {(r["start"], r["end"]) for r in kept} & {(r["start"], r["end"]) for r in _r47(out)}


def test_r47_adds_nothing_without_a_gap():
    out, admitted = _case(skip=())
    assert _r47(out) == [] and admitted == [] and len(out) == 12
