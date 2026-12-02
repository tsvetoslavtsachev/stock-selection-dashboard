"""
ПНЛ17 (02.12.2026): повторно подадените тримесечия, вариант 1, по решението на Ц. на
СТОП Б („пусни отделен бриф и да направим тестовете“). Тримесечие, преподадено в
по-късен отчет F с отклонение над 0,5%, пази първата си стойност, ако самият F я
сглобява от натрупаните си нива, а новата не.

  * формата на PPG: Q1 382 в първия 10-Q, 385 във втория, чието полугодие 819 минус
    Q2 437 дава 382: печели 382 (и като единично тримесечие, и като ниво 1);
  * истинска поправка: във втория 10-Q и полугодието е ново (822 = 385 + 437): печели 385;
  * няма с какво да се сравни в F (в него само единичното тримесечие): по-късното, 385;
  * „нито една“: F сглобява трето число: остава както днес, по-късното (решението на Ц.:
    разширението отива в отделен бриф);
  * „и двете“ (F сглобява число на по-малко от 0,5% и от старата, и от новата): по-късното;
  * разлика под 0,5% не е повторно подаване, дори F да сглобява нещо до старата;
  * точката във времето: преди F правилото няма какво да прави.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parents[3]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from research.fundamentals import pit  # noqa: E402

PANEL_COLS = [
    "ticker", "cik", "concept", "unit",
    "period_start", "period_end", "filed", "form", "fy", "fp", "value",
]


def _row(start, end, filed, value, form="10-Q"):
    return {"ticker": "TST", "cik": "1", "concept": "net_income", "unit": "USD",
            "period_start": start, "period_end": end, "filed": filed,
            "form": form, "fy": None, "fp": "", "value": value}


def _df(rows, bar):
    df = pd.DataFrame(rows, columns=PANEL_COLS)
    for c in ("period_start", "period_end", "filed"):
        df[c] = pd.to_datetime(df[c])
    df["value"] = pd.to_numeric(df["value"])
    return df[df["filed"] <= pd.Timestamp(bar)]


def _ttm(rows, bar):
    return pit.ttm_window(_df(rows, bar))


def _q1_2026(rows, bar):
    """Стойността на Q1 2026 в таблицата на тримесечията (as_known_at)."""
    q = pit._quarters_for_flow(_df(rows, bar))
    return float(q.loc[q["period_end"] == pd.Timestamp("2026-03-31"), "value"].iloc[0])


# 2025 по тримесечия 100/110/120/130 (FY 460), 2026: Q1 в първия 10-Q 382.
_BASE = [
    _row("2025-01-01", "2025-03-31", "2025-05-01", 100),
    _row("2025-04-01", "2025-06-30", "2025-08-01", 110),
    _row("2025-01-01", "2025-06-30", "2025-08-01", 210),
    _row("2025-07-01", "2025-09-30", "2025-11-01", 120),
    _row("2025-01-01", "2025-09-30", "2025-11-01", 330),
    _row("2025-01-01", "2025-12-31", "2026-02-20", 460, "10-K"),
    _row("2026-01-01", "2026-03-31", "2026-04-29", 382),
    _row("2025-01-01", "2025-03-31", "2026-04-29", 100),
]
_F = "2026-07-29"


def _second_10q(q1, h1, with_h1=True):
    rows = [_row("2026-01-01", "2026-03-31", _F, q1),
            _row("2026-04-01", "2026-06-30", _F, 437)]
    if with_h1:
        rows.append(_row("2026-01-01", "2026-06-30", _F, h1))
    return rows


def test_ppg_old_value_returns_and_wins():
    rows = _BASE + _second_10q(385, 819)
    assert _ttm(rows, "2026-08-01")["value"] == 120 + 130 + 382 + 437
    assert _q1_2026(rows, "2026-08-01") == 382


def test_true_restatement_new_value_wins():
    rows = _BASE + _second_10q(385, 822)
    assert _ttm(rows, "2026-08-01")["value"] == 120 + 130 + 385 + 437
    assert _q1_2026(rows, "2026-08-01") == 385


def test_nothing_to_compare_latest_wins():
    rows = _BASE + _second_10q(385, None, with_h1=False)
    assert _ttm(rows, "2026-08-01")["value"] == 120 + 130 + 385 + 437
    assert _q1_2026(rows, "2026-08-01") == 385


def test_neither_stays_as_today():
    # 830 - 437 = 393: нито 382, нито 385; остава по-късното (решението на Ц.)
    rows = _BASE + _second_10q(385, 830)
    assert _q1_2026(rows, "2026-08-01") == 385


def test_small_difference_is_not_a_refiling():
    # 383 спрямо 382 е под 0,5%: не е повторно подадено, по-късното печели както днес
    rows = _BASE + _second_10q(383, 819)
    assert _q1_2026(rows, "2026-08-01") == 383


def test_both_return_latest_wins():
    # 820,5 - 437 = 383,5: в рамките на 0,5% и от 382, и от 385 (и двете): по-късното
    rows = _BASE + _second_10q(385, 820.5)
    assert _q1_2026(rows, "2026-08-01") == 385


def test_under_threshold_even_if_f_leans_old():
    # 383,5 спрямо 382 е под 0,5%; F сглобява 380,5 (близо до старата, далеч от новата),
    # но тримесечието не е повторно подадено: по-късното печели както днес
    rows = _BASE + _second_10q(383.5, 817.5)
    assert _q1_2026(rows, "2026-08-01") == 383.5


def test_point_in_time_before_f():
    rows = _BASE + _second_10q(385, 819)
    assert _q1_2026(rows, "2026-05-15") == 382
    assert _ttm(rows, "2026-05-15")["value"] == 110 + 120 + 130 + 382
