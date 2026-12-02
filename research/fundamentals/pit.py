"""
Point-in-time (PIT) accessor for the EDGAR fundamental panel.

The panel (edgar_pit_panel.csv.gz) is the immutable evidence: one row per raw fact
filing, each stamped with the date it became public (``filed``). This module answers
the backtest question "what was KNOWN about company X on date D?" with NO lookahead:
only rows with ``filed <= D`` are ever consulted.

Two kinds of concept
--------------------
* STOCK (balance-sheet snapshot: equity, assets, cash, debt, current liabilities,
  shares) — a level at an instant. as_known_at picks, per company, the fact with
  the latest ``period_end`` among those filed on/before D; ties broken by latest
  ``filed`` (a restatement supersedes the original for the same instant).

* FLOW (income / cash-flow: revenues, net_income, operating_income, gross_profit,
  D&A, operating_cash_flow, capex, buybacks, dividends_paid) — accumulates over a
  period. We report the TTM (trailing twelve months) = the sum of the last four
  DISTINCT quarters known at D.

The quarter problem (the delicate part)
---------------------------------------
XBRL flow facts come at mixed durations because filers report cumulative
year-to-date figures alongside (sometimes) the discrete quarter:

    ~90 days   -> a discrete fiscal quarter          (use directly)
    ~180 days  -> H1 year-to-date  (Q1+Q2)
    ~270 days  -> 9-month year-to-date (Q1+Q2+Q3)
    ~360 days  -> full year (FY, from the 10-K)      (= Q1+Q2+Q3+Q4)

To get clean quarters we:
  1. Take, per fiscal year, the best-known figure at each cumulative horizon
     (discrete-Q if present; else the YTD level).
  2. DIFFERENCE consecutive cumulative levels within a fiscal year to recover the
     discrete quarter: Q2 = H1 - Q1, Q3 = 9M - H1, Q4 = FY - 9M. When a discrete
     ~90-day fact is directly present we prefer it over the differenced value
     (fewer rounding artifacts), but the FY-minus-9M path is the only way to get Q4.
  3. TTM = the latest twelve months that contiguous pieces tile with no hole (a
     piece is a quarter, or a multi-quarter block such as H1 when Q1 was never
     tagged), ending at the concept's latest quarter or one quarter before it; else
     NaN (an honest gap, not a partial-year or years-old figure masquerading as
     the trailing twelve months). See ``ttm_window``.

The fiscal year of a fact is its PERIOD START (Q1, H1, 9M and FY of one year share
it), never the filing's ``fy`` stamp: SEC stamps comparative periods with the new
filing's fy, so grouping by fy paired FY25 with 9M FY26 (WDAY) and skipped quarters
(ПНЛ7, 14.10.2026).
"""

from __future__ import annotations

import logging
from datetime import date, datetime

import numpy as np
import pandas as pd

logger = logging.getLogger("pit")

# Concept taxonomy ----------------------------------------------------------------
STOCK_CONCEPTS = frozenset({
    "stockholders_equity",
    "total_assets",
    "current_liabilities",
    "cash_and_equivalents",
    "total_debt",
    "shares_outstanding",
})

FLOW_CONCEPTS = frozenset({
    "revenues",
    "gross_profit",
    "operating_income",
    "net_income",
    "depreciation_amortization",
    "operating_cash_flow",
    "capex",
    "buybacks",
    "dividends_paid",
})

ALL_CONCEPTS = STOCK_CONCEPTS | FLOW_CONCEPTS

# Duration classification (days). A fiscal quarter is ~91d; filers vary (13 vs 14
# week quarters), so we bucket by nearest cumulative horizon rather than exact.
_Q_DAYS = 91
_TOL = 25          # +/- window around each horizon
_HORIZONS = {1: 91, 2: 182, 3: 273, 4: 365}   # n-quarters-cumulative -> nominal days

# Periodic reports only (an 8-K earnings release is not the statement); a 12-month
# fact only from an annual form (prefix match: 10-K, 10-K/A, 10-KT, 20-F, 20-F/A).
_PERIODIC_FORMS = frozenset({"10-Q", "10-Q/A", "10-QT", "10-K", "10-K/A", "10-KT", "20-F", "20-F/A"})
_ANNUAL_PREFIXES = ("10-K", "20-F")
_DAY = pd.Timedelta(days=1)
_NS_DAY = _DAY.value   # nanoseconds in a day: whole-day keys for the guard
_JOIN_TOL = 7          # days: two pieces join if one starts within a week of the other's end
# A TTM whose window ends more than this many days before the ticker's latest
# revenues period_end is NaN (100 = the G6 threshold), except a sum of exactly 0:
# "stopped" means zero, and zero does not go stale (buybacks, dividends that ended).
# On since Ц. 19.11.2026 (PNL10-RESHENIA.md, Р1 (в) with (б′)): for every flow and,
# through ``stale_ref`` in valuation-organ, for the P/E history too. None = off.
_STALE_TTM_DAYS = 100
# When the latest quarter of the concept itself cannot be tiled, the window may end
# at most this many days earlier (one quarter back); further back is NaN, not a
# years-old sum (EIX net income: no FY2021/FY2022 -> the 12 months to 2021-09-30
# would stand in for 2022-2026). None = fall back without limit. 120, not 100: a
# 16-week first quarter (KR) ends 112 days after the year before it (ПНЛ12, Р5.1).
_FALLBACK_DAYS = 120
# The guard (ПНЛ12, Р2; Ц. 19.11.2026, PNL10-RESHENIA.md): a filed discrete quarter
# that differs by more than this share from the difference of the cumulative levels
# for the same period is dropped, unless it was filed after them or the levels come
# from a restating filing (see ``_guard``). 0.005 = the panel's tolerance everywhere.
_GUARD_TOL = 0.005
# Starts of cumulative levels within this many days of each other are one fiscal
# year: a 10-Q tag may start a day or a few after the 10-K's (ПНЛ12, Р5.2).
_START_TOL = 7
# Р3, вариант (б) (Ц. 19.11.2026; ПНЛ16): the 12-month window is MIXED when it runs
# through a restatement that the annual report has not caught up with yet. The sum is
# never changed; ``ttm_window`` only says so in ``mixed``.
#   seam F = a filing that changes the LATEST known value of a cumulative level
#            (2-4 quarters: H1, 9M, FY) of the concept by more than _GUARD_TOL,
#            for a period that STARTS before the window (one the window covers
#            whole telescopes into the new level: a 10-K/A of the year itself) and
#            ends no earlier than _MIX_BACK_DAYS before the window's start (the
#            window's own comparatives), and by more than
#            _GUARD_TOL of |TTM| (below that the mix is inside the tolerance);
#   mixed  = some piece of the window was filed by a seam F and another piece of
#            the window was filed before F.
# Measured by ПНЛ16 at the bar 2026-09-11 (PNL16-OTCHET.md): 6 of 500 names; the
# re-filed single quarters of the equity table (PPG Q1 2026: 382 -> 385) are not a
# new vintage and are left out on purpose.
_MIX_BACK_DAYS = 366


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def load_panel(path) -> pd.DataFrame:
    """Load the gzipped panel with correct dtypes (dates parsed, value numeric)."""
    df = pd.read_csv(
        path,
        dtype={"ticker": str, "concept": str, "unit": str, "form": str, "fp": str},
        parse_dates=["period_start", "period_end", "filed"],
    )
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["fy"] = pd.to_numeric(df["fy"], errors="coerce")
    return df


def _as_date(d) -> date:
    if isinstance(d, date) and not isinstance(d, datetime):
        return d
    if isinstance(d, datetime):
        return d.date()
    return pd.Timestamp(d).date()


# ---------------------------------------------------------------------------
# STOCK concepts
# ---------------------------------------------------------------------------
def _latest_stock_value(g: pd.DataFrame) -> float:
    """Given all rows for one (ticker, stock-concept) already filtered to filed<=D,
    return the value at the latest period_end; ties -> latest filed (restatement
    wins for the same instant)."""
    if g.empty:
        return np.nan
    g = g.sort_values(["period_end", "filed"])
    return float(g.iloc[-1]["value"])


# ---------------------------------------------------------------------------
# FLOW concepts -> quarters -> TTM
# ---------------------------------------------------------------------------
def _n_quarters(period_start, period_end) -> int | None:
    """Classify a flow fact's duration into 1..4 cumulative quarters, or None if it
    matches no horizon (e.g. a stray partial period)."""
    if pd.isna(period_start) or pd.isna(period_end):
        return None
    days = (_as_date(period_end) - _as_date(period_start)).days
    for n, nominal in _HORIZONS.items():
        if abs(days - nominal) <= _TOL:
            return n
    return None


def _best_by(records: list[dict], key) -> dict:
    """Collapse duplicate facts (restatements / re-filings of the same period) to the
    single value known 'latest': latest filed wins, then latest period_end. Keyed by
    ``key(record)``; returns {key: {'value','period_end','filed'}}."""
    out: dict = {}
    for r in records:
        k = key(r)
        prev = out.get(k)
        cand = (r["filed"], r["period_end"])
        if prev is None or cand >= (prev["filed"], prev["period_end"]):
            out[k] = {"value": r["value"], "period_end": r["period_end"], "filed": r["filed"]}
    return out


def _flow_records(g: pd.DataFrame) -> list[dict]:
    """The usable flow facts of one (ticker, concept), each tagged with ``ndur``.

    * Only periodic reports (10-Q / 10-K / 20-F and their /A, T variants): an 8-K
      earnings release is not the filed statement.
    * A ~12-month fact only from an ANNUAL form. 10-Qs carry stray 12-month facts
      (FIX 10-Q of 2026-04-23: "2025-01-01..2025-12-31 = 1.83bn", the Q1 figure
      under a full-year context); latest-filed-wins would let it beat the 10-K.
    * No ``fy`` filter: the fiscal year is read from the period itself (see
      ``_segments``), never from the filing's ``fy`` stamp."""
    if g.empty:
        return []
    g = g[g["period_start"].notna() & g["period_end"].notna() & g["value"].notna()]
    if "form" in g.columns:
        g = g[g["form"].isin(_PERIODIC_FORMS)]
    if g.empty:
        return []
    g = g.copy()
    g["ndur"] = [_n_quarters(ps, pe) for ps, pe in zip(g["period_start"], g["period_end"])]
    g = g[g["ndur"].notna()]
    g["ndur"] = g["ndur"].astype(int)
    if "form" in g.columns:
        annual = g["form"].str.startswith(_ANNUAL_PREFIXES, na=False)
        g = g[(g["ndur"] < 4) | annual]
    return _refiled(g.to_dict("records"))


def _refiled(recs: list[dict]) -> list[dict]:
    """ПНЛ17 (вариант 1): a quarter refiled in a later report F with a value off by more
    than _GUARD_TOL from its FIRST value keeps the first value when F itself still adds
    up to it and not to the new one. Повторно подаденото тримесечие пази първата си
    стойност, ако самият отчет F я сглобява от натрупаните си нива, а новата не.

        implied = C - front - back   (C: a cumulative level of F covering the quarter;
                                      front: a lower level of F with C's start, or F's
                                      discrete quarters; back: F's discrete quarters)
        old wins  <=>  some implied == first and no implied == new   (within _GUARD_TOL)

    PPG Q1 2026: 382 in the 10-Q of 2026-04-29, 385 in the 10-Q of 2026-07-29, whose
    H1 819 - Q2 437 = 382. F adding up to neither: asked once more with F's other refiled
    quarters at their first values (ПНЛ18, below). Nothing in F to add up, or F adding up
    to the new value, to both or still to neither: latest-filed wins as before. The verdict reads only F, so it is
    point-in-time. ПНЛ17 measured it at the bar 2026-09-11: 15 of 15 changed sums moved
    toward the independent sum (PNL17-OTCHET.md)."""
    if _GUARD_TOL is None:
        return recs

    def off(a: float, b: float) -> bool:
        return abs(a - b) > _GUARD_TOL * max(abs(a), abs(b), 1.0)

    by_filed: dict = {}
    for r in recs:
        by_filed.setdefault(r["filed"], []).append(r)
    first: dict = {}
    fix: dict = {}
    for i in sorted((i for i, r in enumerate(recs) if r["ndur"] == 1), key=lambda i: recs[i]["filed"]):
        r = recs[i]
        f = first.setdefault((r["period_start"], r["period_end"]), r)
        if f is r or not (r["filed"] > f["filed"] and off(r["value"], f["value"])):
            continue
        frecs = by_filed[r["filed"]]
        implied = _added_up(frecs, r)
        old = any(not off(v, f["value"]) for v in implied)
        new = any(not off(v, r["value"]) for v in implied)
        if implied and not old and not new:
            # ПНЛ18: „нито една“. F преписва и съседните тримесечия, а натрупаните му нива
            # се връщат към старите стойности. Питаме отново, като всяко друго единично
            # тримесечие на F, преписано с над _GUARD_TOL спрямо първата си стойност
            # (подадена преди F), влиза с първата си стойност:
            #     implied' = C - front' - back'
            #     old wins  <=>  some implied' == first and no implied' == new
            # PPG 10-Q 2025-10-29: 9M 1276, Q1 378 (first 373), Q2 458 (first 450), Q3 453;
            # 1276 - 378 - 453 = 445 is neither, 1276 - 373 - 453 = 450 is the first.
            # Only here: where F adds up with its own values (ACGL 10-K 2013, the 2011
            # quarters moved inside an unchanged year) the second question would wrongly
            # pick the old values. ПНЛ18 measured it (PNL18-OTCHET.md): at the bar
            # 2026-09-11 3 of 3 changed sums toward the independent sum.
            def as_first(q):
                p = first.get((q["period_start"], q["period_end"])) if q["ndur"] == 1 else None
                if p is not None and p["filed"] < q["filed"] and off(q["value"], p["value"]):
                    return dict(q, value=p["value"])
                return q
            implied = _added_up([as_first(q) for q in frecs], r)
            old = any(not off(v, f["value"]) for v in implied)
            new = any(not off(v, r["value"]) for v in implied)
        if old and not new:
            fix[i] = f["value"]
    if not fix:
        return recs
    return [dict(r, value=fix[i]) if i in fix else r for i, r in enumerate(recs)]


def _added_up(frecs: list[dict], q: dict) -> list[float]:
    """Every value of the quarter ``q`` that the report's own facts ``frecs`` add up to
    (see _refiled): each cumulative level covering q, minus the rest of it from frecs."""
    def near(a, b) -> bool:
        return abs((a - b).days) <= _JOIN_TOL

    ps, pe = q["period_start"], q["period_end"]
    disc = [r for r in frecs if r["ndur"] == 1 and not (near(r["period_start"], ps) and near(r["period_end"], pe))]

    def tile(start, end):
        if near(start - _DAY, end):
            return 0.0
        tot, cur = 0.0, start
        for _ in range(4):
            h = [r for r in disc if near(r["period_start"], cur)]
            if not h:
                return None
            tot += h[-1]["value"]
            if near(h[-1]["period_end"], end):
                return tot
            cur = h[-1]["period_end"] + _DAY
        return None

    tol = pd.Timedelta(days=_JOIN_TOL)
    out = []
    for c in sorted((r for r in frecs if r["ndur"] >= 2), key=lambda r: r["ndur"]):
        if not (c["period_start"] <= ps + tol and c["period_end"] >= pe - tol):
            continue
        if near(c["period_start"], ps):
            front = 0.0
        else:
            low = [r for r in frecs if 2 <= r["ndur"] < c["ndur"]
                   and near(r["period_start"], c["period_start"]) and near(r["period_end"], ps - _DAY)]
            front = low[-1]["value"] if low else tile(c["period_start"], ps - _DAY)
        back = 0.0 if near(c["period_end"], pe) else tile(pe + _DAY, c["period_end"])
        if front is not None and back is not None:
            out.append(c["value"] - front - back)
    return out


def _segments(recs: list[dict]) -> list[dict]:
    """Contiguous pieces of the flow, each covering 1..4 fiscal quarters:
    {begin, end, nq, value, kind, filed, fy, q_index}.

    * kind "q": a discrete ~90-day fact, taken as filed (latest filed per period).
    * kind "d": a difference of two cumulative levels of ONE fiscal year. A fiscal
      year is identified by its START (``period_start``): Q1, H1, 9M and FY of a year
      share it, whatever ``fy`` each filing stamps on them (SEC stamps a comparative
      period with the NEW filing's fy -> WDAY's 9M FY26 and FY25 both under fy 2025).
      Adjacent known levels m < n give a piece of n - m quarters (H1 alone after the
      year start = 2 quarters; FY - 9M = Q4). The lower level is taken as known when
      the upper one was filed (same vintage): after a divestiture the restated 9M
      minus the old 10-K FY is no quarter at all (BDX FY25: 21.84bn - 13.54bn).
    A filed quarter that contradicts the levels of its period is dropped (``_guard``)."""
    segs: list[dict] = []
    for (ps, pe), d in _best_by(
        [r for r in recs if r["ndur"] == 1], key=lambda r: (r["period_start"], r["period_end"])
    ).items():
        segs.append({"begin": ps, "end": pe, "nq": 1, "value": d["value"],
                     "kind": "q", "filed": d["filed"], "fy": None, "q_index": None})

    canon = _canonical_starts(recs)
    cum = _best_by(recs, key=lambda r: (canon[r["period_start"]], r["ndur"]))
    hist: dict = {}
    for r in recs:
        hist.setdefault((canon[r["period_start"]], r["ndur"]), []).append(r)
    for ps in sorted({k[0] for k in cum}):
        levels = [n for n in range(1, 5) if (ps, n) in cum]
        if levels == [1]:
            continue  # a lone ~90d level is just the discrete quarter, already above
        if (ps, 4) in cum:
            label = cum[(ps, 4)]["period_end"].year
        else:
            label = (ps + pd.Timedelta(days=364)).year
        prev_n, prev_end = 0, ps - _DAY
        for n in levels:
            top = cum[(ps, n)]
            if prev_n == 0:
                base = 0.0
            else:
                older = [r for r in hist[(ps, prev_n)] if r["filed"] <= top["filed"]]
                base = (_best_by(older, key=lambda r: 0)[0] if older else cum[(ps, prev_n)])["value"]
            segs.append({"begin": prev_end + _DAY, "end": top["period_end"], "nq": n - prev_n,
                         "value": top["value"] - base, "kind": "d", "filed": top["filed"],
                         "fy": label, "q_index": n})
            prev_n, prev_end = n, top["period_end"]
    return _guard(segs, recs)


def _canonical_starts(recs: list[dict]) -> dict:
    """period_start -> the start of its fiscal year's ladder. Starts closer than
    _START_TOL days to the previous one in sorted order are one year when their
    levels COMPLEMENT each other (52/53-week filers: the 10-Q levels 1-3 from
    2025-01-02, the 10-K level 4 from 2025-01-01). Where two starts both carry a
    level (JCI after the Tyco merger: the old FY from 2013-09-28 and Tyco's from
    2013-10-01; YUM's restated calendar years after the China spin-off) they are
    different years of different vintages and stay apart. The ladder's start is the
    one the annual level uses, else the earliest."""
    levels: dict = {}
    for r in recs:
        levels.setdefault(r["period_start"], set()).add(r["ndur"])
    groups: list[list] = []
    for s in sorted(levels):
        if groups and (s - groups[-1][-1]).days <= _START_TOL:
            groups[-1].append(s)
        else:
            groups.append([s])
    canon: dict = {}
    for grp in groups:
        disjoint = sum(len(levels[s]) for s in grp) == len(set().union(*(levels[s] for s in grp)))
        if len(grp) == 1 or not disjoint:
            canon.update({s: s for s in grp})
            continue
        pick = next((s for s in grp if 4 in levels[s]), grp[0])
        canon.update({s: pick for s in grp})
    return canon


def _guard(segs: list[dict], recs: list[dict]) -> list[dict]:
    """Drop a filed discrete quarter (kind "q") that contradicts the cumulative levels
    of the same period (kind "d", one quarter) by more than _GUARD_TOL, e.g. TSCO
    filing the whole year's net income under a Q4 label (1.881bn vs FY - 9M =
    1.012bn). Two exceptions keep the filed quarter:

    * it was filed AFTER the levels: a later quarter is a restatement and wins;
    * the levels come from a RESTATING filing (one that refiles an already known
      period with a value off by more than _GUARD_TOL): its FY minus the old 9M is
      a mix of vintages, not a quarter (DD revenues after a divestiture).

    ПНЛ10 measured this rule at the bar 2026-09-11: 0 of 3 823 agreeing sums moved,
    10 of 10 of classes A and C fixed (PNL10-RESHENIA.md, Р2)."""
    if _GUARD_TOL is None:
        return segs

    def off(a: float, b: float) -> bool:
        return abs(a - b) > _GUARD_TOL * max(abs(a), abs(b), 1.0)

    restating: set = set()
    first: dict = {}
    for r in sorted(recs, key=lambda r: r["filed"]):
        k = (r["period_start"], r["period_end"])
        if k in first and r["filed"] > first[k]["filed"] and off(r["value"], first[k]["value"]):
            restating.add(r["filed"])
        first.setdefault(k, r)
    by_end: dict = {}          # end (whole days) -> one-quarter differences ending then
    for d in segs:
        if d["kind"] == "d" and d["nq"] == 1 and d["filed"] not in restating:
            by_end.setdefault(d["end"].value // _NS_DAY, []).append(d)
    if not by_end:
        return segs
    keep = []
    for s in segs:
        if s["kind"] == "q":
            e = s["end"].value // _NS_DAY
            twins = [d for k in range(e - _JOIN_TOL, e + _JOIN_TOL + 1) for d in by_end.get(k, ())]
            if any(abs((d["begin"] - s["begin"]).days) <= _JOIN_TOL
                   and off(d["value"], s["value"]) and s["filed"] <= d["filed"]
                   for d in twins):
                continue
        keep.append(s)
    return keep


def _chain(segs: list[dict], end, need: int) -> list[dict] | None:
    """Pieces that tile exactly ``need`` quarters back from ``end`` with no hole (each
    piece starts the day after the previous one ends, +/- _JOIN_TOL days). Finest
    pieces first, a filed discrete quarter before a derived one."""
    if need == 0:
        return []
    cands = [s for s in segs if s["nq"] <= need and abs((s["end"] - end).days) <= _JOIN_TOL]
    cands.sort(key=lambda s: (s["nq"], s["kind"] != "q", -pd.Timestamp(s["filed"]).value))
    for s in cands:
        rest = _chain(segs, s["begin"] - _DAY, need - s["nq"])
        if rest is not None:
            return rest + [s]
    return None


def _quarters_for_flow(g: pd.DataFrame) -> pd.DataFrame:
    """All known flow facts for one (ticker, concept) -> a table of DISCRETE quarters:
    columns [fy, q_index, period_end, value].

    A quarter is either filed directly (~90d) or the difference of two adjacent
    cumulative levels of the same fiscal year (Q2 = H1 - Q1, Q3 = 9M - H1,
    Q4 = FY - 9M; see ``_segments``). Where both exist for the same quarter-end the
    filed one wins, unless ``_guard`` dropped it. ``fy`` is the calendar year of the fiscal year's end."""
    segs = [s for s in _segments(_flow_records(g)) if s["nq"] == 1]
    if not segs:
        return pd.DataFrame(columns=["fy", "q_index", "period_end", "value"])
    labels = {s["end"]: (s["fy"], s["q_index"]) for s in segs if s["kind"] == "d"}
    starts = sorted({s["begin"] for s in segs if s["kind"] == "d" and s["q_index"] == 1})
    quarters: dict = {}
    for s in sorted(segs, key=lambda s: (s["kind"] == "q", s["filed"])):
        pe = s["end"]
        fy, qi = labels.get(pe, (None, None))
        if fy is None:
            own = [st for st in starts if st <= s["begin"] and (pe - st).days <= 380]
            st = own[0] if own else s["begin"]   # no ladder yet: a lone Q1 of a new year
            qi = min(4, max(1, round((pe - st).days / 91.3)))
            fy = (st + pd.Timedelta(days=364)).year
        quarters[pe] = {"fy": fy, "q_index": qi, "period_end": pe, "value": s["value"]}
    out = pd.DataFrame(list(quarters.values()))
    return out.sort_values("period_end").reset_index(drop=True)[["fy", "q_index", "period_end", "value"]]


def ttm_window(g: pd.DataFrame, stale_ref=None) -> dict:
    """TTM of one (ticker, concept) from the facts in ``g`` (already filtered to
    filed <= D): the latest twelve months that the facts tile WITHOUT a hole.

    Returns {"value", "start", "end", "q_ends", "stale", "mixed"}; value NaN when no four contiguous
    quarters exist, or when ``stale_ref`` (the ticker's latest revenues period_end)
    is given and the window ends more than _STALE_TTM_DAYS before it: a sum of
    quarters from years ago is not a trailing twelve months (INTC D&A from 2019).
    A stale sum of exactly 0 stays 0 with ``stale`` True: a flow that stopped.
    ``mixed`` (Р3, see _MIX_BACK_DAYS) never changes ``value``."""
    empty = {"value": np.nan, "start": None, "end": None, "q_ends": [], "stale": False, "mixed": False}
    recs = _flow_records(g)
    segs = _segments(recs)
    if not segs:
        return empty
    last = max(s["end"] for s in segs)
    for end in sorted({s["end"] for s in segs}, reverse=True):
        if _FALLBACK_DAYS is not None and (last - end).days > _FALLBACK_DAYS:
            break
        ch = _chain(segs, end, 4)
        if ch is None:
            continue
        value = float(sum(s["value"] for s in ch))
        stale = (stale_ref is not None and _STALE_TTM_DAYS is not None and not pd.isna(stale_ref)
                 and (pd.Timestamp(stale_ref) - end).days > _STALE_TTM_DAYS)
        if stale and value != 0.0:
            return {**empty, "end": end, "stale": True}
        return {"value": value, "start": ch[0]["begin"],
                "end": end, "q_ends": [s["end"] for s in ch], "stale": stale,
                "mixed": _mixed(recs, ch, value)}
    return empty


def _mixed(recs: list[dict], ch: list[dict], value: float) -> bool:
    """Р3: does the window ``ch`` (sum ``value``) mix two vintages? See _MIX_BACK_DAYS."""
    if _GUARD_TOL is None:
        return False

    def off(a: float, b: float, scale: float) -> bool:
        return abs(a - b) > _GUARD_TOL * scale

    start = ch[0]["begin"]
    floor = start - pd.Timedelta(days=_MIX_BACK_DAYS)
    last: dict = {}
    seams: set = set()
    for r in sorted(recs, key=lambda r: r["filed"]):
        k = (r["period_start"], r["period_end"])
        p = last.get(k)
        if (p is not None and r["filed"] > p["filed"] and r["ndur"] >= 2 and k[1] >= floor
                and (start - k[0]).days > _JOIN_TOL
                and off(r["value"], p["value"], max(abs(r["value"]), abs(p["value"]), 1.0))
                and off(r["value"], p["value"], max(abs(value), 1.0))):
            seams.add(r["filed"])
        if p is None or r["filed"] > p["filed"]:
            last[k] = r
    return any(s["filed"] in seams and any(o["filed"] < s["filed"] for o in ch) for s in ch)


def _ttm_from_quarters(qdf: pd.DataFrame) -> float:
    """Sum the last four DISTINCT quarters (by period_end). Requires exactly four
    distinct quarter end-dates; fewer -> NaN (no partial-year TTM). Kept for callers
    that hold a quarter table; ``as_known_at`` uses ``ttm_window``."""
    if qdf.empty:
        return np.nan
    q = qdf.drop_duplicates(subset=["period_end"], keep="last")
    q = q.sort_values("period_end")
    if len(q) < 4:
        return np.nan
    last4 = q.tail(4)
    return float(last4["value"].sum())


# ---------------------------------------------------------------------------
# Public accessor
# ---------------------------------------------------------------------------
def as_known_at(panel: pd.DataFrame, as_of) -> pd.DataFrame:
    """Return a wide DataFrame (index=ticker) of every concept's value KNOWN at
    ``as_of`` with no lookahead:

      * stock concepts   -> the level at the latest period_end filed on/before D;
      * flow concepts    -> a ``<concept>_ttm`` column = sum of the last 4 distinct
                            known quarters (and the raw concept column left NaN).

    Only rows with ``filed <= as_of`` are consulted.
    """
    as_of_ts = pd.Timestamp(_as_date(as_of))
    known = panel[panel["filed"] <= as_of_ts]

    tickers = sorted(known["ticker"].dropna().unique())
    result: dict[str, dict] = {t: {} for t in tickers}

    # STOCK concepts.
    for concept in STOCK_CONCEPTS:
        sub = known[known["concept"] == concept]
        for ticker, g in sub.groupby("ticker"):
            result[ticker][concept] = _latest_stock_value(g)

    # FLOW concepts -> TTM (a window stale against revenues is NaN).
    rev_end = known[known["concept"] == "revenues"].groupby("ticker")["period_end"].max()
    for concept in FLOW_CONCEPTS:
        sub = known[known["concept"] == concept]
        for ticker, g in sub.groupby("ticker"):
            w = ttm_window(g, stale_ref=rev_end.get(ticker))
            result[ticker][f"{concept}_ttm"] = w["value"]

    wide = pd.DataFrame.from_dict(result, orient="index")
    wide.index.name = "ticker"

    # Stable column order: stock concepts, then <flow>_ttm.
    cols = [c for c in sorted(STOCK_CONCEPTS) if c in wide.columns]
    cols += [f"{c}_ttm" for c in sorted(FLOW_CONCEPTS) if f"{c}_ttm" in wide.columns]
    wide = wide.reindex(columns=cols)
    return wide.sort_index()


def as_known_at_ticker(panel: pd.DataFrame, ticker: str, as_of) -> dict:
    """Convenience: the concept dict for a single ticker (used in tests/spot checks)."""
    one = panel[panel["ticker"] == ticker]
    wide = as_known_at(one, as_of)
    if ticker not in wide.index:
        return {}
    return wide.loc[ticker].to_dict()
