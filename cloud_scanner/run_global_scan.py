#!/usr/bin/env python3
"""ApexPulse Global Market Feed — Standalone Multi-Index Cloud Scanner.

Runs a two-stage ~1,040+ global index funnel on GitHub Actions (CPU/GPU),
outputting schema_version 2 JSON (`signals/apexpulse_signals.json`).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import math
import os
import re
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

import numpy as np
import pandas as pd
import yfinance as yf

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/json,*/*",
}

FALLBACK_ASX = [
    "BHP.AX", "CBA.AX", "CSL.AX", "NAB.AX", "WBC.AX", "ANZ.AX", "MQG.AX",
    "FMG.AX", "RIO.AX", "WDS.AX", "STO.AX", "WES.AX", "WOW.AX", "COL.AX",
    "ALL.AX", "GMG.AX", "TCL.AX", "JHX.AX", "XRO.AX", "WTC.AX", "PME.AX",
    "DRO.AX", "REA.AX", "TLS.AX", "QAN.AX", "PLS.AX", "PDN.AX", "NST.AX",
]

ASX_ETFS = [
    "VAS.AX", "A200.AX", "IOZ.AX", "VGS.AX", "IVV.AX", "NDQ.AX", "DHHF.AX",
    "VDHG.AX", "VHY.AX", "HACK.AX", "ROBO.AX", "ACDC.AX", "WIRE.AX", "VBTC.AX",
    "EETH.AX", "GOLD.AX", "PMGOLD.AX", "ETPMAG.AX", "OOO.AX",
]

FALLBACK_NDX = [
    "NVDA", "MSFT", "AAPL", "GOOGL", "AMZN", "META", "TSLA", "AVGO", "NFLX",
    "AMD", "COST", "PLTR", "ADBE", "CRM", "QQQ",
]

US_ETFS = [
    "QQQ", "SPY", "IWM", "VTI", "VOO", "SMH", "SOXX", "ARKK", "XLF", "XLE",
    "XLK",
]

NIKKEI_AND_TSX_GLOBAL = [
    ("7203.T", "Nikkei 225"), ("6758.T", "Nikkei 225"), ("9984.T", "Nikkei 225"),
    ("8035.T", "Nikkei 225"), ("6857.T", "Nikkei 225"), ("8306.T", "Nikkei 225"),
    ("7974.T", "Nikkei 225"), ("9983.T", "Nikkei 225"), ("6501.T", "Nikkei 225"),
    ("6098.T", "Nikkei 225"), ("4063.T", "Nikkei 225"), ("6861.T", "Nikkei 225"),
    ("8058.T", "Nikkei 225"), ("8001.T", "Nikkei 225"), ("8766.T", "Nikkei 225"),
    ("9432.T", "Nikkei 225"), ("7011.T", "Nikkei 225"), ("6981.T", "Nikkei 225"),
    ("4519.T", "Nikkei 225"), ("7741.T", "Nikkei 225"),
    ("RY.TO", "TSX 60"), ("TD.TO", "TSX 60"), ("SHOP.TO", "TSX 60"),
    ("ENB.TO", "TSX 60"), ("CNQ.TO", "TSX 60"), ("CSU.TO", "TSX 60"),
]

CRYPTO_UNIVERSE = [
    "BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "BNB-USD", "ADA-USD",
    "DOGE-USD", "AVAX-USD", "LINK-USD", "DOT-USD", "TRX-USD", "TON11419-USD",
    "SHIB-USD", "LTC-USD", "BCH-USD", "UNI7083-USD", "NEAR-USD",
    "APT21794-USD", "SUI20947-USD", "ARB11841-USD", "OP-USD", "AAVE-USD",
]

COMMODITY_UNIVERSE = [
    "GOLD.AX", "PMGOLD.AX", "ETPMAG.AX", "OOO.AX",
    "GC=F", "SI=F", "CL=F", "BZ=F", "HG=F", "NG=F", "PL=F", "PA=F",
    "GLD", "SLV", "USO", "COPX",
]

BULL_WORDS = {
    "beat", "beats", "surge", "surges", "record", "upgrade", "upgraded",
    "dividend", "buyback", "contract", "approval", "approved", "rally",
    "rallies", "growth", "profit", "strong", "outperform", "breakout",
    "boost", "bullish", "upside", "expansion", "partnership", "rebound",
}

BEAR_WORDS = {
    "miss", "misses", "downgrade", "plunge", "plunges", "lawsuit",
    "impairment", "dilution", "halt", "drop", "drops", "fall", "slump",
    "loss", "warning", "bearish", "selloff", "cut", "probe", "fraud",
    "recall", "crash", "overvalued", "risk", "deficit",
}


def fetch_url_text(url: str, timeout: int = 12) -> str:
    try:
        req = urllib.request.Request(url, headers=HEADERS)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("utf-8", errors="ignore")
    except Exception:
        return ""


def extract_wiki_column(
    url: str, col_candidates: list[str], min_rows: int = 25
) -> list[str]:
    html = fetch_url_text(url)
    if not html:
        return []
    for tbl in re.findall(
        r'<table[^>]*class="[^"]*wikitable[^"]*"[^>]*>(.*?)</table>',
        html,
        re.S,
    ):
        rows = re.findall(r"<tr[^>]*>(.*?)</tr>", tbl, re.S)
        if len(rows) < min_rows:
            continue
        hdrs = [
            re.sub(r"<[^>]+>", "", c).strip().lower()
            for c in re.findall(r"<t[hd][^>]*>(.*?)</t[hd]>", rows[0], re.S)
        ]
        idx = next(
            (
                i
                for i, h in enumerate(hdrs)
                for cand in col_candidates
                if cand in h
            ),
            None,
        )
        if idx is None:
            continue
        out = []
        for row in rows[1:]:
            cells = [
                re.sub(r"<[^>]+>", "", c).strip()
                for c in re.findall(r"<t[hd][^>]*>(.*?)</t[hd]>", row, re.S)
            ]
            if len(cells) > idx and cells[idx]:
                out.append(re.sub(r"\[.*?\]", "", cells[idx]).strip())
        if len(out) >= min_rows:
            return out
    return []


def fetch_nasdaq100_live() -> list[str]:
    raw = fetch_url_text("https://api.nasdaq.com/api/quote/list-type/nasdaq100")
    if not raw:
        return []
    try:
        rows = json.loads(raw)["data"]["data"]["rows"]
        return [
            str(r["symbol"]).strip().replace(".", "-")
            for r in rows
            if r.get("symbol")
        ]
    except Exception:
        return []


def load_priority_watchlist(path: str | None) -> list[str]:
    if not path or not os.path.isfile(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        raw_syms = data.get("symbols", []) if isinstance(data, dict) else []
        out = []
        seen = set()
        for item in raw_syms:
            sym = str(item).strip().upper()
            if sym and sym not in seen:
                seen.add(sym)
                out.append(sym)
        return out
    except Exception:
        return []


def _infer_asset_class(symbol: str) -> tuple[str, str]:
    up = symbol.upper()
    if up in {"GOLD.AX", "PMGOLD.AX", "ETPMAG.AX", "OOO.AX", "WIRE.AX"} or up.endswith("=F"):
        return ("Commodities", "Watchlist")
    if up.endswith("-USD") or up.endswith("-AUD"):
        return ("Crypto", "Watchlist")
    if up.endswith(".AX"):
        return ("ASX", "Watchlist")
    for sfx in (".L", ".DE", ".PA", ".AS", ".MC", ".MI", ".BR", ".HE", ".VI", ".SW", ".HK", ".T", ".TO"):
        if up.endswith(sfx):
            return ("Global", "Watchlist")
    return ("US", "Watchlist")


def build_global_universe(
    limit_tickers: int | None = None,
    priority_watchlist: list[str] | None = None,
) -> dict[str, tuple[str, str]]:
    """Builds the live multi-index ticker dictionary (symbol -> (asset_class, index_tag))."""
    meta: dict[str, tuple[str, str]] = {}

    raw_asx = extract_wiki_column(
        "https://en.wikipedia.org/wiki/S%26P/ASX_200", ["code"]
    )
    asx_list = (
        [f"{c.replace('.AX', '').strip()}.AX" for c in raw_asx if c]
        if raw_asx
        else FALLBACK_ASX
    )
    for sym in asx_list:
        meta[sym] = ("ASX", "ASX 200")
    for sym in ASX_ETFS:
        cls = (
            "Commodities"
            if sym in {"GOLD.AX", "PMGOLD.AX", "ETPMAG.AX", "OOO.AX"}
            else "ASX"
        )
        meta.setdefault(sym, (cls, "ASX ETF"))

    ndx_list = fetch_nasdaq100_live() or FALLBACK_NDX
    for sym in ndx_list:
        meta[sym] = ("US", "Nasdaq 100")
    for sym in US_ETFS:
        meta.setdefault(sym, ("US", "US ETF"))

    raw_sp = extract_wiki_column(
        "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies", ["symbol"]
    )
    for c in raw_sp:
        sym = c.replace(".", "-").strip()
        if sym:
            meta.setdefault(sym, ("US", "S&P 500"))

    for c in extract_wiki_column(
        "https://en.wikipedia.org/wiki/FTSE_100_Index", ["ticker"]
    ):
        sym = c.rstrip(".").replace(".", "-").strip()
        if sym:
            meta.setdefault(f"{sym}.L", ("Global", "FTSE 100"))

    for c in extract_wiki_column(
        "https://en.wikipedia.org/wiki/EURO_STOXX_50", ["ticker"]
    ):
        sym = c.strip()
        if sym:
            meta.setdefault(sym, ("Global", "Euro Stoxx 50"))

    for c in extract_wiki_column(
        "https://en.wikipedia.org/wiki/Hang_Seng_Index", ["ticker"]
    ):
        m = re.search(r"(\d+)", c)
        if m:
            meta.setdefault(f"{int(m.group(1)):04d}.HK", ("Global", "Hang Seng"))

    for sym, tag in NIKKEI_AND_TSX_GLOBAL:
        meta.setdefault(sym, ("Global", tag))

    for sym in CRYPTO_UNIVERSE:
        meta.setdefault(sym, ("Crypto", "Crypto Top"))
    for sym in COMMODITY_UNIVERSE:
        meta.setdefault(sym, ("Commodities", "Commodities"))

    for sym in (priority_watchlist or []):
        meta.setdefault(sym, _infer_asset_class(sym))

    if limit_tickers is not None and limit_tickers > 0:
        # Take a balanced sample across asset classes when limit_tickers is set (smoke tests).
        buckets: dict[str, list[str]] = {}
        for s, (cls, _) in meta.items():
            buckets.setdefault(cls, []).append(s)
        sampled: dict[str, tuple[str, str]] = {}
        for sym in (priority_watchlist or []):
            if sym in meta and len(sampled) < limit_tickers:
                sampled[sym] = meta[sym]
        idx = 0
        while len(sampled) < limit_tickers:
            progressed = False
            for cls_list in buckets.values():
                if idx < len(cls_list):
                    s = cls_list[idx]
                    sampled[s] = meta[s]
                    progressed = True
                    if len(sampled) >= limit_tickers:
                        break
            if not progressed:
                break
            idx += 1
        return sampled

    return meta


def fetch_fx_to_aud_map() -> tuple[dict[str, float], float]:
    defaults = {
        "AUDUSD=X": 0.65,
        "AUDEUR=X": 0.61,
        "AUDGBP=X": 0.51,
        "AUDHKD=X": 5.05,
        "AUDJPY=X": 99.0,
        "AUDCAD=X": 0.90,
    }
    rates: dict[str, float] = {}
    try:
        fx_df = yf.download(
            list(defaults.keys()),
            period="5d",
            interval="1d",
            group_by="ticker",
            threads=True,
            progress=False,
        )
        for pair, fb in defaults.items():
            try:
                s = fx_df[pair]["Close"].dropna()
                val = float(s.iloc[-1]) if not s.empty else fb
                rates[pair] = val if val > 0.1 else fb
            except Exception:
                rates[pair] = fb
    except Exception:
        rates = dict(defaults)

    aud_usd = round(rates["AUDUSD=X"], 4)
    gbp_to_aud = 1.0 / rates["AUDGBP=X"]
    fx_map = {
        "AUD": 1.0,
        "USD": 1.0 / rates["AUDUSD=X"],
        "EUR": 1.0 / rates["AUDEUR=X"],
        "GBP": gbp_to_aud,
        "GBp": gbp_to_aud / 100.0,
        "HKD": 1.0 / rates["AUDHKD=X"],
        "JPY": 1.0 / rates["AUDJPY=X"],
        "CAD": 1.0 / rates["AUDCAD=X"],
    }
    return fx_map, aud_usd


def currency_for_symbol(symbol: str) -> str:
    u = symbol.upper()
    if u.endswith(".AX"):
        return "AUD"
    if u.endswith(".L"):
        return "GBp"
    if any(
        u.endswith(s)
        for s in (".DE", ".PA", ".AS", ".MC", ".MI", ".BR", ".HE", ".VI")
    ):
        return "EUR"
    if u.endswith(".HK"):
        return "HKD"
    if u.endswith(".T"):
        return "JPY"
    if u.endswith(".TO"):
        return "CAD"
    return "USD"


def ema_series(arr: np.ndarray, period: int) -> np.ndarray:
    alpha = 2.0 / (period + 1.0)
    out = np.empty_like(arr, dtype=float)
    out[0] = float(arr[0])
    for i in range(1, len(arr)):
        out[i] = alpha * float(arr[i]) + (1.0 - alpha) * out[i - 1]
    return out


def compute_rsi(closes: np.ndarray, period: int = 14) -> float:
    if len(closes) < period + 1:
        return 50.0
    deltas = np.diff(closes)
    gains = np.where(deltas > 0, deltas, 0.0)
    losses = np.where(deltas < 0, -deltas, 0.0)
    avg_gain = float(np.mean(gains[:period]))
    avg_loss = float(np.mean(losses[:period]))
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + float(gains[i])) / period
        avg_loss = (avg_loss * (period - 1) + float(losses[i])) / period
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    return round(100.0 - (100.0 / (1.0 + avg_gain / avg_loss)), 2)


def compute_atr(
    highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 14
) -> float:
    if len(closes) < 2:
        return float(closes[-1]) * 0.02
    trs = [
        max(
            float(highs[i] - lows[i]),
            abs(float(highs[i] - closes[i - 1])),
            abs(float(lows[i] - closes[i - 1])),
        )
        for i in range(1, len(closes))
    ]
    if len(trs) < period:
        return float(np.mean(trs))
    val = float(np.mean(trs[:period]))
    for tr in trs[period:]:
        val = (val * (period - 1) + tr) / period
    return val


def analyze_bars(
    symbol: str,
    asset_class: str,
    index_tag: str,
    df_sym: pd.DataFrame,
    fx_map: dict[str, float],
) -> dict | None:
    clean = df_sym.dropna(subset=["Close", "High", "Low"])
    if len(clean) < 30:
        return None
    closes = clean["Close"].to_numpy(dtype=float)
    highs = clean["High"].to_numpy(dtype=float)
    lows = clean["Low"].to_numpy(dtype=float)
    vols = (
        clean["Volume"].fillna(0).to_numpy(dtype=float)
        if "Volume" in clean
        else np.zeros_like(closes)
    )

    current = float(closes[-1])
    prev = float(closes[-2]) if len(closes) >= 2 else current
    if current <= 0 or math.isnan(current):
        return None
    daily_pct = ((current - prev) / prev * 100.0) if prev > 0 else 0.0

    currency = currency_for_symbol(symbol)
    fx = fx_map.get(currency, fx_map["USD"])
    price_aud = current * fx

    sma20 = float(np.mean(closes[-20:]))
    sma50 = (
        float(np.mean(closes[-50:]))
        if len(closes) >= 50
        else float(np.mean(closes))
    )
    sma200 = (
        float(np.mean(closes[-200:]))
        if len(closes) >= 200
        else float(np.mean(closes))
    )
    ema20 = float(ema_series(closes, 20)[-1])
    macd_line = ema_series(closes, 12) - ema_series(closes, 26)
    macd_sig = ema_series(macd_line, 9)
    macd = float(macd_line[-1])
    macd_signal = float(macd_sig[-1])
    macd_hist = macd - macd_signal
    rsi14 = compute_rsi(closes)
    atr14 = compute_atr(highs, lows, closes)
    atr_pct = (atr14 / current * 100.0) if current > 0 else 2.0
    bb_std = float(np.std(closes[-20:]))
    bb_upper = sma20 + 2.0 * bb_std
    bb_lower = sma20 - 2.0 * bb_std
    avg_vol = (
        float(np.mean(vols[-21:-1]))
        if len(vols) >= 21
        else float(np.mean(vols))
    )
    vol_ratio = (float(vols[-1]) / avg_vol) if avg_vol > 0 else 1.0

    def ret(n: int) -> float:
        idx = max(0, len(closes) - 1 - n)
        b = float(closes[idx])
        return ((current - b) / b * 100.0) if b > 0 else 0.0

    r5, r20, r60, r252 = ret(5), ret(20), ret(60), ret(250)
    h52, l52 = float(np.max(highs)), float(np.min(lows))
    sup, res = float(np.min(lows[-20:])), float(np.max(highs[-20:]))

    if current > sma20 > sma50 > sma200:
        trend = "Strong Uptrend"
    elif current > sma50 and current <= sma20:
        trend = "Pullback in Uptrend"
    elif current > sma200 and current > sma50:
        trend = "Bullish Momentum"
    elif current < sma50 and current < sma200:
        trend = "Downtrend / Recovery Watch"
    else:
        trend = "Sideways Consolidation"

    short_p = (
        50
        + (
            14
            if 46 <= rsi14 <= 66
            else (9 if 34 <= rsi14 < 46 else (-12 if rsi14 > 75 else 2))
        )
        + (10 if macd_hist > 0 else -6)
        + (9 if current > ema20 else 0)
        + (8 if vol_ratio >= 1.25 else 0)
    )
    mid_p = (
        50
        + (12 if current > sma50 else -4)
        + (8 if sma20 > sma50 else 0)
        + (10 if r60 > 8 else (-8 if r60 < -15 else 0))
        + (8 if macd_hist > 0 else 0)
    )
    long_p = (
        50
        + (14 if current > sma200 else -6)
        + (12 if r252 > 12 else (-8 if r252 < -20 else 0))
        + (6 if current > sma50 else 0)
    )
    overall_p = round(0.30 * short_p + 0.35 * mid_p + 0.35 * long_p, 1)

    return {
        "symbol": symbol,
        "asset_class": asset_class,
        "index_tag": index_tag,
        "short_pre": int(np.clip(round(short_p), 10, 98)),
        "mid_pre": int(np.clip(round(mid_p), 10, 98)),
        "long_pre": int(np.clip(round(long_p), 10, 98)),
        "overall_pre": overall_p,
        "technicals": {
            "current_price": round(current, 4),
            "prev_close": round(prev, 4),
            "daily_change_pct": round(daily_pct, 2),
            "currency": currency,
            "aud_fx_rate": round(fx, 5),
            "price_aud": round(price_aud, 4),
            "sma_20": round(sma20, 4),
            "sma_50": round(sma50, 4),
            "sma_200": round(sma200, 4),
            "ema_20": round(ema20, 4),
            "rsi_14": round(rsi14, 2),
            "macd": round(macd, 4),
            "macd_signal": round(macd_signal, 4),
            "macd_hist": round(macd_hist, 4),
            "atr_14": round(atr14, 4),
            "atr_pct": round(atr_pct, 2),
            "bb_upper": round(bb_upper, 4),
            "bb_lower": round(bb_lower, 4),
            "volume_ratio_20d": round(vol_ratio, 2),
            "ret_5d_pct": round(r5, 2),
            "ret_20d_pct": round(r20, 2),
            "ret_60d_pct": round(r60, 2),
            "ret_252d_pct": round(r252, 2),
            "high_52w": round(h52, 4),
            "low_52w": round(l52, 4),
            "support_level": round(sup, 4),
            "resistance_level": round(res, 4),
            "trend_label": trend,
            "sparkline": [round(float(x), 4) for x in closes[-60:]],
        },
    }


def fetch_asx_intel(symbol: str) -> tuple[dict, list[dict]]:
    if not symbol.endswith(".AX"):
        return (
            {
                "source": "Market Derived",
                "summary_note": "Global / international listing",
            },
            [],
        )
    code = symbol.replace(".AX", "")
    stats_raw = fetch_url_text(
        f"https://asx.api.markitdigital.com/asx-research/1.0/companies/{code}/key-statistics",
        timeout=8,
    )
    ann_raw = fetch_url_text(
        f"https://asx.api.markitdigital.com/asx-research/1.0/companies/{code}/announcements?count=8&market_sensitive=false",
        timeout=8,
    )
    fund: dict = {
        "source": "ASX Official (MarkitDigital)",
        "summary_note": f"ASX listed ({code})",
    }
    anns: list[dict] = []
    try:
        data = (json.loads(stats_raw) or {}).get("data") or {}
        pe = data.get("priceEarningsRatio")
        div_y = data.get("yieldAnnual")
        frank = data.get("frankingPercent")
        fcf = data.get("freeCashFlowYield")
        parts = []
        if pe:
            fund["pe_ratio"] = round(float(pe), 2)
            parts.append(f"P/E {float(pe):.1f}x")
        if div_y:
            fund["dividend_yield_pct"] = round(float(div_y), 2)
            parts.append(f"Yield {float(div_y):.2f}%")
        if frank:
            fund["franking_pct"] = round(float(frank), 1)
            parts.append(f"{float(frank):.0f}% franked")
        if fcf is not None:
            fund["free_cash_flow_yield_pct"] = round(float(fcf), 2)
        if data.get("shareDescription"):
            fund["sector"] = str(data["shareDescription"])
        if parts:
            fund["summary_note"] = " · ".join(parts)
    except Exception:
        pass
    try:
        items = ((json.loads(ann_raw) or {}).get("data") or {}).get(
            "items", []
        )
        for it in items:
            hl = str(it.get("headline") or "").strip()
            if not hl:
                continue
            lh = hl.lower()
            is_ps = bool(it.get("isPriceSensitive"))
            if "3y" in lh or "director" in lh:
                tag = "INSIDER 3Y"
            elif "substantial" in lh or "603" in lh or "604" in lh:
                tag = "SUBSTANTIAL 603/604"
            elif is_ps:
                tag = "PRICE SENSITIVE"
            else:
                tag = "GENERAL"
            anns.append(
                {
                    "date": str(it.get("date") or "")[:10],
                    "headline": hl,
                    "is_price_sensitive": is_ps,
                    "tag": tag,
                }
            )
    except Exception:
        pass
    return fund, anns


def fetch_news_and_social_titles(
    symbol: str, asset_class: str
) -> tuple[list[str], list[str], int]:
    base = symbol.split(".")[0].replace("-USD", "").replace("=F", "")
    q = (
        f"{base} ASX stock"
        if asset_class == "ASX"
        else (
            f"{base} crypto price"
            if asset_class == "Crypto"
            else f"{base} stock investing"
        )
    )
    rss_txt = fetch_url_text(
        f"https://news.google.com/rss/search?q={urllib.parse.quote_plus(q)}&hl=en-AU&gl=AU&ceid=AU:en",
        timeout=8,
    )
    news_titles: list[str] = []
    if rss_txt:
        try:
            root = ET.fromstring(rss_txt)
            for it in root.findall("./channel/item")[:8]:
                t = it.findtext("title")
                if t:
                    news_titles.append(t.strip())
        except Exception:
            pass

    rd_q = base + (" ASX" if asset_class == "ASX" else " stock")
    rd_txt = fetch_url_text(
        f"https://old.reddit.com/search.rss?q={urllib.parse.quote_plus(rd_q)}&sort=new",
        timeout=8,
    )
    rd_titles: list[str] = []
    if rd_txt:
        try:
            root = ET.fromstring(rd_txt)
            ns = {"atom": "http://www.w3.org/2005/Atom"}
            for entry in root.findall("atom:entry", ns)[:5]:
                t = entry.findtext("atom:title", "", ns)
                if t:
                    rd_titles.append(t.strip())
        except Exception:
            pass
    return news_titles, rd_titles, len(rd_titles)


def score_lexicon(texts: list[str]) -> float:
    if not texts:
        return 0.0
    scores = []
    for txt in texts[:14]:
        words = re.findall(r"[a-z]+", txt.lower())
        pos = sum(1 for w in words if w in BULL_WORDS)
        neg = sum(1 for w in words if w in BEAR_WORDS)
        if pos + neg > 0:
            scores.append((pos - neg) / (pos + neg))
        else:
            scores.append(0.0)
    return round(float(np.mean(scores)) * 100.0, 1)


def load_finbert_pipeline():
    try:
        import torch
        from transformers import pipeline

        dev = 0 if torch.cuda.is_available() else -1
        hw = (
            torch.cuda.get_device_name(0)
            if torch.cuda.is_available()
            else "GitHub Actions Cloud CPU"
        )
        print(f"Loading ProsusAI/finbert on device={dev} ({hw})...")
        clf = pipeline(
            "sentiment-analysis",
            model="ProsusAI/finbert",
            device=dev,
            truncation=True,
        )
        return clf, hw
    except Exception as exc:
        print(f"FinBERT unavailable ({exc}); using financial lexicon scorer.")
        return None, "Cloud Quant Scanner"


def select_finalists(
    stage1: list[dict],
    limit: int,
    priority_watchlist: list[str] | None = None,
) -> list[dict]:
    selected_map: dict[str, dict] = {}
    if priority_watchlist:
        by_sym = {x["symbol"].upper(): x for x in stage1}
        for sym in priority_watchlist:
            hit = by_sym.get(sym.upper())
            if hit is not None:
                selected_map[hit["symbol"]] = hit
                if len(selected_map) >= limit:
                    return list(selected_map.values())
    quotas = [
        (lambda x: x["asset_class"] == "ASX", 18),
        (lambda x: x["index_tag"] == "Nasdaq 100", 15),
        (lambda x: x["index_tag"] == "S&P 500", 12),
        (lambda x: x["asset_class"] == "Global", 12),
        (lambda x: x["asset_class"] == "Crypto", 6),
        (lambda x: x["asset_class"] == "Commodities", 6),
    ]
    for pred, n in quotas:
        pool = [x for x in stage1 if pred(x)]
        for item in sorted(pool, key=lambda x: x["overall_pre"], reverse=True)[:n]:
            selected_map[item["symbol"]] = item
            if len(selected_map) >= limit:
                return list(selected_map.values())
    for key in ("short_pre", "mid_pre", "long_pre"):
        for item in sorted(stage1, key=lambda x: x[key], reverse=True)[:10]:
            selected_map.setdefault(item["symbol"], item)
            if len(selected_map) >= limit:
                return list(selected_map.values())
    for item in sorted(stage1, key=lambda x: x["overall_pre"], reverse=True):
        if len(selected_map) >= limit:
            break
        selected_map.setdefault(item["symbol"], item)
    return list(selected_map.values())[:limit]


def run_scan(
    output_path: str,
    finalists_limit: int = 75,
    limit_tickers: int | None = None,
    skip_finbert: bool = False,
    skip_gemini: bool = False,
    watchlist_path: str = "cloud_scanner/watchlist.json",
) -> dict:
    priority_watchlist = load_priority_watchlist(watchlist_path)
    if priority_watchlist:
        print(f"Priority watchlist loaded ({len(priority_watchlist)} tickers): {priority_watchlist}")
    universe_meta = build_global_universe(
        limit_tickers=limit_tickers,
        priority_watchlist=priority_watchlist,
    )
    all_tickers = list(universe_meta.keys())
    print(f"Total global unique listings queued: {len(all_tickers)}")

    fx_map, aud_usd_rate = fetch_fx_to_aud_map()
    print(f"Live AUD/USD: {aud_usd_rate}")

    stage1_candidates: list[dict] = []
    chunk_size = 100
    for i in range(0, len(all_tickers), chunk_size):
        chunk = all_tickers[i : i + chunk_size]
        print(
            f"Stage 1 batch {i // chunk_size + 1}/{(len(all_tickers) - 1) // chunk_size + 1} "
            f"({len(chunk)} listings)..."
        )
        data = yf.download(
            chunk,
            period="1y",
            interval="1d",
            group_by="ticker",
            threads=True,
            auto_adjust=True,
            progress=False,
        )
        for sym in chunk:
            try:
                df_sym = (
                    data[sym]
                    if isinstance(data.columns, pd.MultiIndex)
                    else data
                )
                cls, idx_tag = universe_meta[sym]
                row = analyze_bars(sym, cls, idx_tag, df_sym, fx_map)
                if row is not None:
                    stage1_candidates.append(row)
            except Exception:
                continue

    print(
        f"Stage 1 finished: {len(stage1_candidates)} / {len(all_tickers)} global listings analyzed."
    )
    finalists = select_finalists(
        stage1_candidates,
        finalists_limit,
        priority_watchlist=priority_watchlist,
    )
    print(f"Selected {len(finalists)} balanced finalists for Stage 2 research.")

    finbert_pipe = None
    hw_name = "Cloud Lexicon Quant"
    if not skip_finbert:
        finbert_pipe, hw_name = load_finbert_pipeline()

    def fetch_intel_bundle(cand: dict) -> tuple[dict, dict, list[dict], list[str], list[str], int]:
        sym = cand["symbol"]
        cls = cand["asset_class"]
        fund, anns = fetch_asx_intel(sym)
        news_titles, rd_titles, rd_count = fetch_news_and_social_titles(sym, cls)
        return cand, fund, anns, news_titles, rd_titles, rd_count

    intel_bundles = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(fetch_intel_bundle, c) for c in finalists]
        for fut in as_completed(futures):
            try:
                intel_bundles.append(fut.result())
            except Exception:
                continue

    ai_mode_label = (
        "Cloud FinBERT Neural" if finbert_pipe is not None else "Cloud Quant Scanner"
    )
    signals: list[dict] = []
    for cand, fund, anns, news_titles, rd_titles, rd_count in intel_bundles:
        sym = cand["symbol"]
        cls = cand["asset_class"]
        idx_tag = cand["index_tag"]
        tech = cand["technicals"]
        all_texts = news_titles + rd_titles + [a["headline"] for a in anns[:4]]

        if finbert_pipe is not None and all_texts:
            try:
                preds = finbert_pipe(all_texts[:14], batch_size=16)
                vals = [
                    float(p["score"])
                    if p["label"].lower() == "positive"
                    else (
                        -float(p["score"])
                        if p["label"].lower() == "negative"
                        else 0.0
                    )
                    for p in preds
                ]
                fb_sent = round(float(np.mean(vals)) * 100.0, 1)
            except Exception:
                fb_sent = score_lexicon(all_texts)
        else:
            fb_sent = score_lexicon(all_texts)

        has_insider = any(
            a["tag"] in {"INSIDER 3Y", "SUBSTANTIAL 603/604"} for a in anns[:5]
        )
        has_ps = any(a["is_price_sensitive"] for a in anns[:4])
        pe = fund.get("pe_ratio")
        frank = fund.get("franking_pct") or 0
        div_y = fund.get("dividend_yield_pct") or 0

        short_s = int(
            np.clip(
                round(cand["short_pre"] + fb_sent * 0.16 + (5 if has_ps else 0)),
                12,
                98,
            )
        )
        mid_s = int(
            np.clip(
                round(cand["mid_pre"] + fb_sent * 0.14 + (8 if has_insider else 0)),
                12,
                98,
            )
        )
        long_s = int(
            np.clip(
                round(
                    cand["long_pre"]
                    + fb_sent * 0.10
                    + (8 if (pe and 8 <= pe <= 28) else 0)
                    + (6 if div_y >= 2.5 else 0)
                    + (5 if frank >= 50 else 0)
                ),
                12,
                98,
            )
        )
        overall_s = int(round(0.30 * short_s + 0.35 * mid_s + 0.35 * long_s))
        h_scores = {"short": short_s, "mid": mid_s, "long": long_s}
        best_h = max(h_scores, key=lambda k: h_scores[k])
        h_score = h_scores[best_h]
        verdict = (
            "STRONG BUY"
            if h_score >= 76
            else ("BUY" if h_score >= 62 else ("WATCH" if h_score >= 46 else "AVOID"))
        )

        info_name = fund.get("sector") or sym
        bulls = [
            f"{idx_tag}: {tech['trend_label']} with 60d momentum {tech['ret_60d_pct']:+.1f}% and RSI(14) {tech['rsi_14']:.1f}.",
            f"{ai_mode_label} sentiment across {len(all_texts)} headlines/filings: {fb_sent:+.1f}/100.",
        ]
        if fund.get("summary_note"):
            bulls.append(f"Fundamentals ({fund['source']}): {fund['summary_note']}.")
        if has_insider:
            bulls.append(
                "Recent ASX Director (3Y) or Substantial Holder (603/604) disclosure detected."
            )

        bears = [
            f"Daily volatility ATR {tech['atr_pct']:.1f}% — respect stop-loss below support {tech['support_level']}.",
        ]
        if tech["rsi_14"] > 70:
            bears.append(
                f"Extended RSI ({tech['rsi_14']:.1f}) favors patience with a Limit Buy pullback."
            )
        if fb_sent < -15:
            bears.append(
                f"Detected cautious/negative news tone ({fb_sent:+.1f}/100)."
            )

        summary = (
            f"{sym} ({idx_tag} · {cls}) scored {overall_s}/100 ({verdict}, best {best_h}-term) "
            f"via {ai_mode_label} ({fb_sent:+.1f}/100 over {len(all_texts)} texts; {tech['trend_label']})."
        )

        signals.append(
            {
                "symbol": sym,
                "name": info_name,
                "asset_class": cls,
                "index_tag": idx_tag,
                "best_horizon": best_h,
                "short_score": short_s,
                "mid_score": mid_s,
                "long_score": long_s,
                "overall_score": overall_s,
                "confidence": min(96, max(42, int(round(h_score * 0.85 + 10)))),
                "verdict": verdict,
                "finbert_sentiment": fb_sent,
                "texts_analyzed": len(all_texts),
                "reddit_count": rd_count,
                "ai_mode": ai_mode_label,
                "technicals": tech,
                "fundamentals": fund,
                "asx_announcements": anns[:6],
                "headline_reason": f"{idx_tag} · {tech['trend_label']} · AI {fb_sent:+.0f}",
                "executive_summary": summary,
                "bull_thesis": bulls[:4],
                "bear_thesis": bears[:3],
                "top_headlines": news_titles[:5],
            }
        )

    signals.sort(key=lambda x: x["overall_score"], reverse=True)

    g_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if g_key and not skip_gemini:
        try:
            from google import genai

            client = genai.Client(api_key=g_key)
            print("Enhancing Top 20 picks with Gemini 4 (gemini-4-hydrogen)...")
            for sig in signals[:20]:
                try:
                    g_prompt = (
                        "Provide a concise JSON object with keys executive_summary (string), "
                        "bull_thesis (array of 3 strings), bear_thesis (array of 3 strings) "
                        f"for {sig['symbol']} ({sig['index_tag']}, {sig['asset_class']}). "
                        f"Price: {sig['technicals']['current_price']} {sig['technicals']['currency']}, "
                        f"RSI: {sig['technicals']['rsi_14']}, 60d: {sig['technicals']['ret_60d_pct']}%, "
                        f"Sentiment: {sig['finbert_sentiment']}, Headlines: {sig['top_headlines']}"
                    )
                    resp = client.interactions.create(
                        model="gemini-4-hydrogen",
                        input=g_prompt,
                        response_format={
                            "type": "text",
                            "mime_type": "application/json",
                            "schema": {
                                "type": "object",
                                "properties": {
                                    "executive_summary": {"type": "string"},
                                    "bull_thesis": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                    },
                                    "bear_thesis": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                    },
                                },
                                "required": [
                                    "executive_summary",
                                    "bull_thesis",
                                    "bear_thesis",
                                ],
                            },
                        },
                    )
                    if resp.output_text:
                        memo = json.loads(resp.output_text)
                        sig["executive_summary"] = memo.get(
                            "executive_summary", sig["executive_summary"]
                        )
                        sig["bull_thesis"] = memo.get(
                            "bull_thesis", sig["bull_thesis"]
                        )
                        sig["bear_thesis"] = memo.get(
                            "bear_thesis", sig["bear_thesis"]
                        )
                        sig["ai_mode"] = f"{ai_mode_label} + Gemini 4"
                except Exception:
                    continue
        except Exception as exc:
            print(f"Gemini enrichment skipped ({exc}).")

    payload = {
        "schema_version": 2,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "gpu_device": hw_name,
        "total_scanned": len(stage1_candidates),
        "deep_researched_count": len(signals),
        "aud_usd_rate": aud_usd_rate,
        "signals": signals,
    }

    out_dir = os.path.dirname(os.path.abspath(output_path))
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    print(
        f"Saved {len(signals)} opportunities (from {len(stage1_candidates)} scanned) -> {output_path}"
    )

    return payload


def main() -> None:
    parser = argparse.ArgumentParser(
        description="ApexPulse Global Multi-Index Cloud Scanner"
    )
    parser.add_argument(
        "--output",
        default="signals/apexpulse_signals.json",
        help="Path to write apexpulse_signals.json",
    )
    parser.add_argument(
        "--finalists",
        type=int,
        default=75,
        help="Number of top finalists for Stage 2 sentiment & deep research",
    )
    parser.add_argument(
        "--limit-tickers",
        type=int,
        default=None,
        help="Optional cap on total tickers (useful for quick smoke tests)",
    )
    parser.add_argument(
        "--skip-finbert",
        action="store_true",
        help="Use fast built-in financial lexicon instead of downloading FinBERT",
    )
    parser.add_argument(
        "--skip-gemini",
        action="store_true",
        help="Skip Gemini 4 Top-20 enrichment even if GEMINI_API_KEY is set",
    )
    parser.add_argument(
        "--watchlist",
        default="cloud_scanner/watchlist.json",
        help="Optional JSON file with priority watchlist symbols guaranteed Stage 2 research",
    )
    args = parser.parse_args()

    run_scan(
        output_path=args.output,
        finalists_limit=args.finalists,
        limit_tickers=args.limit_tickers,
        skip_finbert=args.skip_finbert,
        skip_gemini=args.skip_gemini,
        watchlist_path=args.watchlist,
    )


if __name__ == "__main__":
    main()
