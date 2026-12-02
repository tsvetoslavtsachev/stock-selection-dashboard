"""
ПНЛ16 (02.12.2026): Р3, вариант (б) по решението на Ц. от 19.11.2026. Когато 10-Q
пренапише миналите тримесечия, а годишният отчет още не, 12-те месеца смесват две
реколти до следващия 10-K. Сумата не се пипа; ``ttm_window`` го казва в ``mixed``.

Синтетичните случаи са тези на граничния тест 6 на ПНЛ14 (pnl14/edge_tests.py):
  * тримесечията пренаписани, годишният не: ``mixed`` True, сумата остава 450;
  * годишният пренаписан с 10-K/A, тримесечията не: прозорецът е самата година,
    сумата е новата годишна (440), ``mixed`` False;
  * пренаписващо подаване извън прозореца (или пренаписан период, по-стар от
    година преди прозореца): False;
  * обикновена редица: False.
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


def _ttm(rows, bar):
    df = pd.DataFrame(rows, columns=PANEL_COLS)
    for c in ("period_start", "period_end", "filed"):
        df[c] = pd.to_datetime(df[c])
    df["value"] = pd.to_numeric(df["value"])
    return pit.ttm_window(df[df["filed"] <= pd.Timestamp(bar)])


# Тест 6 на ПНЛ14: 2025 по старата основа Q1 100 / H1 200 / 9M 300 / FY 400.
_BASE6 = [
    _row("2024-01-01", "2024-12-31", "2025-02-20", 380, "10-K"),
    _row("2025-01-01", "2025-03-31", "2025-05-01", 100),
    _row("2025-01-01", "2025-06-30", "2025-08-01", 200),
    _row("2025-01-01", "2025-09-30", "2025-11-01", 300),
    _row("2025-01-01", "2025-12-31", "2026-02-20", 400, "10-K"),
]
# 2026 без пренаписване на 2025: сравнимите са същите.
_CLEAN_2026 = [
    _row("2025-01-01", "2025-03-31", "2026-05-01", 100),
    _row("2026-01-01", "2026-03-31", "2026-05-01", 120),
    _row("2025-01-01", "2025-06-30", "2026-08-01", 200),
    _row("2026-01-01", "2026-06-30", "2026-08-01", 250),
]
# 2026 с пренаписани сравними (отделяне): Q1'25 100 -> 110, H1'25 200 -> 220.
_RESTATED_2026 = [
    _row("2025-01-01", "2025-03-31", "2026-05-01", 110),
    _row("2026-01-01", "2026-03-31", "2026-05-01", 120),
    _row("2025-01-01", "2025-06-30", "2026-08-01", 220),
    _row("2026-01-01", "2026-06-30", "2026-08-01", 250),
]


def test_restated_quarters_without_restated_annual_are_mixed():
    w = _ttm(_BASE6 + _RESTATED_2026, "2026-09-11")
    assert w["mixed"] is True
    # Сумата не мърда: Q3+Q4'25 по старата основа (100 + 100) + H1'26 250 = 450.
    assert w["value"] == 450.0
    assert w["end"] == pd.Timestamp("2026-06-30")


def test_restated_annual_without_restated_quarters_is_not_mixed():
    rows = _BASE6 + [_row("2025-01-01", "2025-12-31", "2026-04-01", 440, "10-K/A")]
    w = _ttm(rows, "2026-04-15")
    assert w["value"] == 440.0          # прозорецът е самата година, по новата реколта
    assert w["mixed"] is False


def test_restating_filing_outside_the_window_is_not_mixed():
    # (1) Подаването от 2025-08-01 пренаписва H1'24, но не дава парче на прозореца.
    early = [_row("2024-01-01", "2024-06-30", "2024-08-01", 150),
             _row("2024-01-01", "2024-06-30", "2025-08-01", 170)]
    w = _ttm(early + _BASE6 + _CLEAN_2026, "2026-09-11")
    assert w["value"] == 450.0
    assert w["mixed"] is False
    # (2) Парче на прозореца идва от 10-K, който пренаписва година отпреди повече от
    #     година преди прозореца (FY2023 в 10-K за 2025): не са сравнимите му.
    old = [_row("2023-01-01", "2023-12-31", "2024-02-20", 300, "10-K"),
           _row("2023-01-01", "2023-12-31", "2026-02-20", 330, "10-K")]
    w = _ttm(old + _BASE6 + _CLEAN_2026, "2026-09-11")
    assert w["mixed"] is False


def test_ordinary_series_is_not_mixed():
    w = _ttm(_BASE6 + _CLEAN_2026, "2026-09-11")
    assert w["value"] == 450.0          # 100 + 100 + 120 + 130
    assert w["mixed"] is False



def test_refiled_single_quarter_is_not_a_new_vintage():
    # Като PPG: 10-Q дава миналото тримесечие още веднъж (таблицата на капитала) с
    # друга стойност, а натрупаните нива не мърдат. Това не е преизчислен отчет.
    rows = _BASE6 + _CLEAN_2026 + [_row("2025-01-01", "2025-03-31", "2026-08-01", 105)]
    w = _ttm(rows, "2026-09-11")
    assert w["value"] == 450.0
    assert w["mixed"] is False


def test_whole_window_from_the_restating_filing_is_one_vintage():
    # Само годишни отчети: прозорецът е годината от 10-K, който пренаписва и
    # предходната година. Няма парче отпреди шева, значи една реколта.
    rows = [_row("2024-01-01", "2024-12-31", "2025-02-20", 380, "10-K"),
            _row("2024-01-01", "2024-12-31", "2026-02-20", 350, "10-K"),
            _row("2025-01-01", "2025-12-31", "2026-02-20", 400, "10-K")]
    w = _ttm(rows, "2026-03-01")
    assert w["value"] == 400.0
    assert w["mixed"] is False


def test_restatement_below_the_tolerance_of_the_sum_is_not_mixed():
    # H1'25 200 -> 201,5: над 0,5% от нивото, но 1,5 е 0,33% от 12-те месеца (450),
    # смесването е под допуска на панела.
    rows = _BASE6 + [
        _row("2025-01-01", "2025-03-31", "2026-05-01", 100),
        _row("2026-01-01", "2026-03-31", "2026-05-01", 120),
        _row("2025-01-01", "2025-06-30", "2026-08-01", 201.5),
        _row("2026-01-01", "2026-06-30", "2026-08-01", 250),
    ]
    w = _ttm(rows, "2026-09-11")
    assert w["value"] == 450.0
    assert w["mixed"] is False
