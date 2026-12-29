"""Live free, zero-API-key external data clients for SupplyPulse Phase 10.

Sources (all tagged data_origin='real', strictly cached and fault-tolerant):
  - Frankfurter ECB FX API: live USD -> INR/SGD/JPY/MYR/EUR exchange rates
  - Open-Meteo Forecast API: 7-day hub weather outlook
  - Open-Meteo Marine API: wave & swell height for coastal port hubs
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any

import pandas as pd
import requests
import streamlit as st

HTTP_TIMEOUT_S = 6

# Matches config/locations/hubs.json verbatim
HUB_CATALOG: list[dict[str, Any]] = [
    {"location_id": "HUB-MAA", "city": "Chennai", "country": "IN", "currency": "INR", "coastal": True, "lat": 13.0827, "lon": 80.2707},
    {"location_id": "HUB-BLR", "city": "Bengaluru", "country": "IN", "currency": "INR", "coastal": False, "lat": 12.9716, "lon": 77.5946},
    {"location_id": "HUB-BOM", "city": "Mumbai", "country": "IN", "currency": "INR", "coastal": True, "lat": 19.0760, "lon": 72.8777},
    {"location_id": "HUB-VTZ", "city": "Visakhapatnam", "country": "IN", "currency": "INR", "coastal": True, "lat": 17.6868, "lon": 83.2185},
    {"location_id": "HUB-NSA", "city": "Navi Mumbai", "country": "IN", "currency": "INR", "coastal": True, "lat": 18.9499, "lon": 72.9512},
    {"location_id": "HUB-SIN", "city": "Singapore", "country": "SG", "currency": "SGD", "coastal": True, "lat": 1.2644, "lon": 103.8220},
    {"location_id": "HUB-TYO", "city": "Tokyo", "country": "JP", "currency": "JPY", "coastal": True, "lat": 35.6762, "lon": 139.6503},
    {"location_id": "HUB-OSA", "city": "Osaka", "country": "JP", "currency": "JPY", "coastal": True, "lat": 34.6937, "lon": 135.5023},
    {"location_id": "HUB-CMB", "city": "Colombo", "country": "LK", "currency": "LKR", "coastal": True, "lat": 6.9497, "lon": 79.8428},
    {"location_id": "HUB-PKG", "city": "Port Klang", "country": "MY", "currency": "MYR", "coastal": True, "lat": 3.0019, "lon": 101.3917},
]

HUB_BY_ID: dict[str, dict[str, Any]] = {h["location_id"]: h for h in HUB_CATALOG}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class LiveApiResult:
    ok: bool
    source: str
    fetched_at: str
    data_origin: str = "real"
    error: str | None = None
    payload: dict[str, Any] = field(default_factory=dict)


def _fetch_fx_raw(base: str = "USD", symbols: str = "INR,SGD,JPY,MYR,EUR") -> LiveApiResult:
    fetched_at = _utc_now_iso()
    url = "https://api.frankfurter.app/latest"
    try:
        resp = requests.get(url, params={"from": base, "to": symbols}, timeout=HTTP_TIMEOUT_S)
        resp.raise_for_status()
        body = resp.json()
        rates = body.get("rates") or {}
        if not isinstance(rates, dict) or not rates:
            return LiveApiResult(ok=False, source="Frankfurter (ECB)", fetched_at=fetched_at, error="Empty FX rates response")
        return LiveApiResult(
            ok=True,
            source="Frankfurter (ECB)",
            fetched_at=fetched_at,
            data_origin="real",
            payload={
                "base": body.get("base", base),
                "as_of_date": body.get("date", ""),
                "rates": {k: float(v) for k, v in rates.items()},
                "note": "LKR is not published by the ECB/Frankfurter feed and is left unavailable rather than fabricated.",
            },
        )
    except Exception as exc:
        return LiveApiResult(
            ok=False,
            source="Frankfurter (ECB)",
            fetched_at=fetched_at,
            error=f"{type(exc).__name__}: {exc}",
        )


def _classify_forecast_risk(wind_gust: float | None, precip_mm: float | None, temp_max: float | None) -> str:
    wg = float(wind_gust or 0.0)
    pr = float(precip_mm or 0.0)
    tm = float(temp_max or 0.0)
    if wg >= 60 or pr >= 25 or tm >= 41:
        return "HIGH"
    if wg >= 40 or pr >= 10 or tm >= 37:
        return "MODERATE"
    return "LOW"


def _fetch_forecast_raw(location_id: str, lat: float, lon: float) -> LiveApiResult:
    fetched_at = _utc_now_iso()
    url = "https://api.open-meteo.com/v1/forecast"
    try:
        resp = requests.get(
            url,
            params={
                "latitude": lat,
                "longitude": lon,
                "daily": "temperature_2m_max,wind_gusts_10m_max,precipitation_sum,weather_code",
                "forecast_days": 7,
                "timezone": "UTC",
            },
            timeout=HTTP_TIMEOUT_S,
        )
        resp.raise_for_status()
        daily = (resp.json() or {}).get("daily") or {}
        dates = daily.get("time") or []
        if not dates:
            return LiveApiResult(ok=False, source="Open-Meteo Forecast", fetched_at=fetched_at, error="Empty forecast payload")

        rows = []
        temps = daily.get("temperature_2m_max") or []
        gusts = daily.get("wind_gusts_10m_max") or []
        precips = daily.get("precipitation_sum") or []
        codes = daily.get("weather_code") or []
        for idx, dt in enumerate(dates):
            tmax = temps[idx] if idx < len(temps) else None
            wg = gusts[idx] if idx < len(gusts) else None
            pr = precips[idx] if idx < len(precips) else None
            wc = codes[idx] if idx < len(codes) else None
            rows.append(
                {
                    "date": dt,
                    "temp_max_c": tmax,
                    "wind_gust_max_kmh": wg,
                    "precip_sum_mm": pr,
                    "weather_code": wc,
                    "forecast_risk": _classify_forecast_risk(wg, pr, tmax),
                }
            )
        return LiveApiResult(
            ok=True,
            source="Open-Meteo Forecast",
            fetched_at=fetched_at,
            data_origin="real",
            payload={"location_id": location_id, "rows": rows},
        )
    except Exception as exc:
        return LiveApiResult(
            ok=False,
            source="Open-Meteo Forecast",
            fetched_at=fetched_at,
            error=f"{type(exc).__name__}: {exc}",
        )


def _classify_sea_risk(wave_m: float | None, swell_m: float | None) -> str:
    w = max(float(wave_m or 0.0), float(swell_m or 0.0))
    if w >= 2.5:
        return "HIGH"
    if w >= 1.5:
        return "MODERATE"
    return "LOW"


def _fetch_marine_raw(location_id: str, lat: float, lon: float, coastal: bool) -> LiveApiResult:
    fetched_at = _utc_now_iso()
    if not coastal:
        return LiveApiResult(
            ok=True,
            source="Open-Meteo Marine",
            fetched_at=fetched_at,
            data_origin="real",
            payload={"location_id": location_id, "status": "inland", "wave_height_m": None, "swell_wave_height_m": None, "sea_risk": "N/A"},
        )
    url = "https://marine-api.open-meteo.com/v1/marine"
    try:
        resp = requests.get(
            url,
            params={
                "latitude": lat,
                "longitude": lon,
                "current": "wave_height,wave_period,swell_wave_height",
                "timezone": "UTC",
            },
            timeout=HTTP_TIMEOUT_S,
        )
        resp.raise_for_status()
        cur = (resp.json() or {}).get("current") or {}
        wave_h = cur.get("wave_height")
        swell_h = cur.get("swell_wave_height")
        wave_p = cur.get("wave_period")
        return LiveApiResult(
            ok=True,
            source="Open-Meteo Marine",
            fetched_at=fetched_at,
            data_origin="real",
            payload={
                "location_id": location_id,
                "status": "coastal",
                "wave_height_m": wave_h,
                "wave_period_s": wave_p,
                "swell_wave_height_m": swell_h,
                "observed_at": cur.get("time", ""),
                "sea_risk": _classify_sea_risk(wave_h, swell_h),
            },
        )
    except Exception as exc:
        return LiveApiResult(
            ok=False,
            source="Open-Meteo Marine",
            fetched_at=fetched_at,
            error=f"{type(exc).__name__}: {exc}",
        )


def _fetch_fx_history_raw(base: str = "USD", symbol: str = "INR", days: int = 90) -> LiveApiResult:
    """Fetch REAL daily historical ECB FX closing rates from Frankfurter (no API key)."""
    fetched_at = _utc_now_iso()
    end_d = date.today()
    start_d = end_d - timedelta(days=max(7, int(days)))
    url = f"https://api.frankfurter.app/{start_d.isoformat()}..{end_d.isoformat()}"
    try:
        resp = requests.get(url, params={"from": base, "to": symbol}, timeout=HTTP_TIMEOUT_S)
        resp.raise_for_status()
        body = resp.json() or {}
        raw_rates = body.get("rates") or {}
        if not isinstance(raw_rates, dict) or not raw_rates:
            return LiveApiResult(ok=False, source="Frankfurter History (ECB)", fetched_at=fetched_at, error="Empty historical FX payload")
        rows = []
        for dt_str in sorted(raw_rates.keys()):
            val = raw_rates[dt_str].get(symbol)
            if val is not None:
                rows.append({"date": dt_str, "rate": float(val)})
        if not rows:
            return LiveApiResult(ok=False, source="Frankfurter History (ECB)", fetched_at=fetched_at, error=f"No rates returned for {base}/{symbol}")
        return LiveApiResult(
            ok=True,
            source="Frankfurter History (ECB)",
            fetched_at=fetched_at,
            data_origin="real",
            payload={"base": base, "symbol": symbol, "days": int(days), "rows": rows},
        )
    except Exception as exc:
        return LiveApiResult(
            ok=False,
            source="Frankfurter History (ECB)",
            fetched_at=fetched_at,
            error=f"{type(exc).__name__}: {exc}",
        )


@st.cache_data(ttl=900, show_spinner=False)
def fetch_fx_rates(base: str = "USD") -> LiveApiResult:
    return _fetch_fx_raw(base=base)


@st.cache_data(ttl=1800, show_spinner=False)
def fetch_fx_history(base: str = "USD", symbol: str = "INR", days: int = 90) -> LiveApiResult:
    return _fetch_fx_history_raw(base=base, symbol=symbol, days=days)


@st.cache_data(ttl=900, show_spinner=False)
def fetch_hub_forecast(location_id: str) -> LiveApiResult:
    hub = HUB_BY_ID.get(location_id)
    if not hub:
        return LiveApiResult(ok=False, source="Open-Meteo Forecast", fetched_at=_utc_now_iso(), error=f"Unknown hub: {location_id}")
    return _fetch_forecast_raw(location_id, hub["lat"], hub["lon"])


@st.cache_data(ttl=900, show_spinner=False)
def fetch_hub_marine(location_id: str) -> LiveApiResult:
    hub = HUB_BY_ID.get(location_id)
    if not hub:
        return LiveApiResult(ok=False, source="Open-Meteo Marine", fetched_at=_utc_now_iso(), error=f"Unknown hub: {location_id}")
    return _fetch_marine_raw(location_id, hub["lat"], hub["lon"], bool(hub["coastal"]))


@st.cache_data(ttl=900, show_spinner=False)
def fetch_all_coastal_marine_df() -> pd.DataFrame:
    """Build a compact table of latest real marine readings for all 10 hubs concurrently."""
    from concurrent.futures import ThreadPoolExecutor

    def _one(hub: dict[str, Any]) -> dict[str, Any]:
        res = _fetch_marine_raw(hub["location_id"], hub["lat"], hub["lon"], bool(hub["coastal"]))
        p = res.payload if res.ok else {}
        return {
            "location_id": hub["location_id"],
            "city": hub["city"],
            "country": hub["country"],
            "status": p.get("status", "error" if not res.ok else "unknown"),
            "wave_height_m": p.get("wave_height_m"),
            "swell_wave_height_m": p.get("swell_wave_height_m"),
            "wave_period_s": p.get("wave_period_s"),
            "sea_risk": p.get("sea_risk", "UNAVAILABLE" if not res.ok else "N/A"),
            "error": res.error or "",
        }

    with ThreadPoolExecutor(max_workers=5) as pool:
        records = list(pool.map(_one, HUB_CATALOG))
    return pd.DataFrame(records)
