# etls/finance_etl.py (thay thế toàn bộ phần liên quan đến fetch)
import logging
from datetime import datetime, timedelta
from typing import List, Dict, Optional
import pandas as pd
import time

log = logging.getLogger("airflow.task")
log.setLevel(logging.INFO)


def _safe_float(v):
    try:
        if v is None:
            return None
        # NaN check
        if v != v:
            return None
        return float(v)
    except Exception:
        return None


def _parse_yf_row(row: dict) -> Dict:
    """
    Expect a dict with keys like 'Open','High','Low','Close','Volume'.
    Return normalized numeric values (or None).
    """
    return {
        "open": _safe_float(row.get("Open")),
        "high": _safe_float(row.get("High")),
        "low": _safe_float(row.get("Low")),
        "close": _safe_float(row.get("Close")),
        "volume": int(row.get("Volume")) if row.get("Volume") is not None and row.get("Volume") == row.get("Volume") else None
    }


def _flatten_row_like(obj) -> dict:
    """
    Flatten a pandas Series or dict that may have tuple keys (MultiIndex).
    Rules:
      - If key is tuple, use last element as column name (str).
      - If Series with MultiIndex index, map each tuple -> last element.
    Returns simple dict mapping string->value.
    """
    # pandas Series or DataFrame row (Series-like)
    try:
        # Series (has .index and .to_dict)
        if hasattr(obj, "index") and hasattr(obj, "to_dict"):
            s = obj
            out = {}
            try:
                # MultiIndex index
                if isinstance(s.index, pd.MultiIndex):
                    for k in s.index:
                        # k is tuple; use last
                        out[str(k[-1])] = s[k]
                else:
                    for k in s.index:
                        if isinstance(k, tuple):
                            out[str(k[-1])] = s[k]
                        else:
                            out[str(k)] = s[k]
                return out
            except Exception:
                # fallback to to_dict then normalize
                d = s.to_dict()
                out = {}
                for k, v in d.items():
                    if isinstance(k, tuple):
                        out[str(k[-1])] = v
                    else:
                        out[str(k)] = v
                return out
    except Exception:
        pass

    # dict-like
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if isinstance(k, tuple):
                out[str(k[-1])] = v
            else:
                out[str(k)] = v
        return out

    # last resort
    try:
        return dict(obj)
    except Exception:
        return {}


def _single_fetch_with_retries(sym: str, start: str, end: str, retries: int = 3, pause: float = 0.6) -> Optional[dict]:
    """
    Try multiple single-ticker fetch methods with retries:
      1) yf.download(sym, start, end)
      2) yf.Ticker(sym).history(start,end)
      3) yf.download(sym, end=end, period="7d") -> take last row
    Returns parsed flattened row dict or None.
    """
    import yfinance as yf

    for attempt in range(1, retries + 1):
        # 1) yf.download
        try:
            df = yf.download(sym, start=start, end=end, progress=False, threads=False)
            if df is not None and not df.empty:
                series_row = df.dropna(how='all').iloc[0]
                flat = _flatten_row_like(series_row)
                return _parse_yf_row(flat)
        except Exception as e:
            log.debug("Attempt %d yf.download single failed for %s: %s", attempt, sym, e)

        # 2) Ticker.history
        try:
            t = yf.Ticker(sym)
            df2 = t.history(start=start, end=end)
            if df2 is not None and not df2.empty:
                series_row = df2.dropna(how='all').iloc[0]
                flat = _flatten_row_like(series_row)
                return _parse_yf_row(flat)
        except Exception as e:
            log.debug("Attempt %d Ticker.history failed for %s: %s", attempt, sym, e)

        # 3) period fallback: last available in last 7 days
        try:
            df3 = yf.download(sym, end=end, period="7d", progress=False, threads=False)
            if df3 is not None and not df3.empty:
                series_row = df3.dropna(how='all').iloc[-1]
                flat = _flatten_row_like(series_row)
                return _parse_yf_row(flat)
        except Exception as e:
            log.debug("Attempt %d yf.download(period) failed for %s: %s", attempt, sym, e)

        # backoff
        time.sleep(pause * attempt)

    return None


def _last_available_from_history(sym: str, end: str, lookback_days: int = 7) -> Optional[Dict]:
    """
    Fetch last available row before `end` up to lookback_days.
    """
    import yfinance as yf
    try:
        df_hist = yf.download(sym, end=end, period=f"{lookback_days}d", progress=False, threads=False)
        if df_hist is not None and not df_hist.empty:
            series_row = df_hist.dropna(how='all').iloc[-1]
            flat = _flatten_row_like(series_row)
            return _parse_yf_row(flat)
    except Exception as e:
        log.debug("History fallback failed for %s ending %s: %s", sym, end, e)
    return None


def fetch_finance_for_date(date_obj: datetime, tickers: List[str], fallback_lookback_days: int = 5) -> List[Dict]:
    """
    Fetch daily market data for given tickers from Yahoo Finance for a single date.
    Returns list of dict records for each ticker (symbol, date, open, high, low, close, volume).
    Behavior:
      - Try bulk download (multiple tickers) for the date range [start, end)
      - If bulk doesn't contain a ticker's row, fallback to single fetch with retries
      - If still missing, fallback to last available historical value within lookback
    """
    try:
        import yfinance as yf
    except Exception as e:
        log.exception("yfinance import failed: %s", e)
        raise

    results: List[Dict] = []
    date_str = date_obj.strftime("%Y-%m-%d")
    start = date_str
    end = (date_obj + timedelta(days=1)).strftime("%Y-%m-%d")

    df_bulk = None
    try:
        df_bulk = yf.download(tickers, start=start, end=end, group_by='ticker', progress=False, threads=False)
        log.info("Bulk fetch for %s attempted. df_bulk is None? %s. empty? %s",
                 date_str, df_bulk is None, (df_bulk is not None and df_bulk.empty))
        if df_bulk is not None:
            try:
                log.info("df_bulk.shape: %s", getattr(df_bulk, "shape", None))
                log.debug("df_bulk.columns sample: %s", list(df_bulk.columns)[:20])
            except Exception:
                pass
    except Exception as e:
        log.warning("yfinance.bulk download failed for %s: %s", date_str, e)
        df_bulk = None

    for sym in tickers:
        row_vals = {"symbol": sym, "date": date_str, "open": None, "high": None, "low": None, "close": None, "volume": None}

        # Try parse bulk result (supports MultiIndex and non-MultiIndex)
        if df_bulk is not None and not df_bulk.empty:
            try:
                if isinstance(df_bulk.columns, pd.MultiIndex):
                    top_levels = list(df_bulk.columns.get_level_values(0))
                    if sym in top_levels:
                        sub = df_bulk[sym]
                        if sub is not None and not sub.empty:
                            series_row = sub.dropna(how='all').iloc[0]
                            flat = _flatten_row_like(series_row)
                            row_vals.update(_parse_yf_row(flat))
                    else:
                        log.debug("%s not present in bulk top-level columns for %s", sym, date_str)
                else:
                    # Non-MultiIndex: if only 1 ticker was requested, df_bulk corresponds to that symbol
                    try:
                        if len(tickers) == 1:
                            series_row = df_bulk.dropna(how='all').iloc[0]
                            flat = _flatten_row_like(series_row)
                            row_vals.update(_parse_yf_row(flat))
                        else:
                            # ambiguous non-multiindex result for multiple tickers -> skip bulk parse
                            log.debug("Non-MultiIndex bulk returned for multiple tickers on %s; skipping bulk parse for %s", date_str, sym)
                    except Exception:
                        log.debug("Parsing non-MultiIndex bulk for %s failed", sym)
            except Exception as e:
                log.debug("Parsing bulk df for %s failed: %s", sym, e)

        # Single-ticker fallback (with retries)
        if row_vals["close"] is None:
            fetched = _single_fetch_with_retries(sym, start, end, retries=3, pause=0.6)
            if fetched:
                row_vals.update(fetched)
            else:
                # History fallback: last available before date
                hist = _last_available_from_history(sym, end=end, lookback_days=fallback_lookback_days)
                if hist:
                    log.info("Using history fallback for %s on %s", sym, date_str)
                    row_vals.update(hist)
                else:
                    log.warning("No data found for %s on %s after all fallbacks", sym, date_str)

        results.append(row_vals)
        # small pause to reduce rate-limit when iterating many tickers
        time.sleep(0.04)

    log.info("Completed Yahoo Finance fetch for %s → %d records", date_str, len(results))
    return results