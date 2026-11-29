# ApexPulse Global Market Feed

Automated multi-index quantitative & `ProsusAI/finbert` sentiment feed scanning **ALL ASX 200, ALL Nasdaq 100, ALL S&P 500, FTSE 100, Euro Stoxx 50, Hang Seng, Nikkei 225 leaders, TSX 60, Major Crypto & Commodities (~1,040+ global listings)** 4 times every trading weekday via GitHub Actions.

> **Disclaimer:** Educational & quantitative market telemetry only — not financial advice.

## Schedule (UTC & AEDT)
- `23:30 UTC` (Sun–Thu) -> ~10:30 AEDT (ASX Market Open)
- `02:30 UTC` (Mon–Fri) -> ~13:30 AEDT (ASX Midday Scan)
- `05:30 UTC` (Mon–Fri) -> ~16:30 AEDT (ASX Close Wrap)
- `21:15 UTC` (Mon–Fri) -> ~08:15 AEDT (US Nasdaq & S&P 500 Close Wrap)

## Pipeline Architecture
1. **Stage 1 — Broad Global Index Funnel:** Fetches live index constituents, downloads 1-year daily OHLCV bars, normalizes multi-currency pricing into AUD (including `GBp` UK pence scaling), and computes SMA 20/50/200, EMA-20, RSI-14, MACD, ATR-14, Bollinger Bands, and Short/Mid/Long preliminary scores.
2. **Stage 2 — Deep Intelligence & Neural Sentiment:** Selects balanced top finalists across all indices and horizons (plus optional priority symbols in `cloud_scanner/watchlist.json`), gathers public exchange disclosures, news headlines & community discussions, and scores text tone with `ProsusAI/finbert` (with optional Gemini enrichment when `GEMINI_API_KEY` is configured as a repository secret).
3. **Output Schema (`signals/apexpulse_signals.json`):** Publishes `schema_version: 2` JSON consumed by the ApexPulse mobile client.
