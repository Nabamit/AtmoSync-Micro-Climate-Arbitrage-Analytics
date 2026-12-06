"""
AtmoSync Spoilage Arbitrage & Micro-Climate Executive Dashboard
(Power BI-Inspired Light Corporate Styling)

Tailored specifically to AtmoSync's domain:
- Live container micro-climate telemetry (Temp, Drift, Humidity, Door Events)
- Ocean weather & vessel sea movement (Wave Height, SST, Wind, AIS Speed/Heading)
- Q10 kinetic spoilage degradation & shelf-life monitoring
- Spoilage Arbitrage sell-region recommendations & wholesale avocado market prices

Styled with the clean light corporate Power BI aesthetic from the reference screenshots:
monochrome charcoal (#595959), warm slate grays (#9ca3af, #d4d4d8), soft peach (#f2d2be),
semantic green/red alerts, rounded panel cards, left icon navigation rail, field-parameter
KPI cards, inline matrix data bars, and interactive info popovers.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st
from dotenv import load_dotenv
from google.cloud import bigquery
from google.oauth2 import service_account

load_dotenv()

DATASET = os.getenv("BQ_ANALYTICS_DATASET", "weather_analytics")
LOCATION = os.getenv("BQ_LOCATION", "US")
KEY_PATH = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "service-account-key.json")

PALETTE = {
    "charcoal": "#595959",
    "charcoal_dark": "#3f3f46",
    "slate_mid": "#9ca3af",
    "gray_light": "#d4d4d8",
    "peach": "#f2d2be",
    "peach_bg": "#f7ece5",
    "border": "#d4d4d8",
    "border_strong": "#71717a",
    "bg_canvas": "#f6f7f9",
    "card_bg": "#ffffff",
    "footer_bg": "#f4f4f5",
    "green": "#16a34a",
    "red": "#dc2626",
    "amber": "#d97706",
    "text_primary": "#27272a",
    "text_muted": "#71717a",
}

PORTS_REF = pd.DataFrame(
    [
        {"port_id": "MZO", "port_name": "Manzanillo (Origin)", "lat": 19.05, "lon": -104.32, "role": "Origin"},
        {"port_id": "LAX", "port_name": "Los Angeles", "lat": 33.74, "lon": -118.26, "role": "Secondary Market"},
        {"port_id": "OAK", "port_name": "Oakland (SF Bay)", "lat": 37.80, "lon": -122.28, "role": "Secondary Market"},
        {"port_id": "SEA", "port_name": "Seattle", "lat": 47.60, "lon": -122.34, "role": "Primary Market"},
    ]
)


# ---------------------------------------------------------------------------
# BigQuery Client & Resilient Data Loader
# ---------------------------------------------------------------------------
@st.cache_resource
def get_bq_client() -> bigquery.Client | None:
    try:
        info = dict(st.secrets["gcp_service_account"])
        creds = service_account.Credentials.from_service_account_info(info)
        return bigquery.Client(credentials=creds, project=info["project_id"], location=LOCATION)
    except Exception:
        pass

    try:
        if KEY_PATH and os.path.exists(KEY_PATH):
            creds = service_account.Credentials.from_service_account_file(KEY_PATH)
            return bigquery.Client(credentials=creds, project=os.getenv("GCP_PROJECT_ID"), location=LOCATION)
        if os.getenv("GCP_PROJECT_ID"):
            return bigquery.Client(project=os.getenv("GCP_PROJECT_ID"), location=LOCATION)
    except Exception:
        return None
    return None


@st.cache_data(ttl=60)
def _query_bq(sql: str) -> pd.DataFrame:
    client = get_bq_client()
    if client is None:
        raise RuntimeError("No BigQuery client configured.")
    job_config = bigquery.QueryJobConfig(maximum_bytes_billed=200 * 1024 * 1024)
    return client.query(sql, job_config=job_config).to_dataframe()


def _table(name: str) -> str:
    client = get_bq_client()
    assert client is not None
    return f"`{client.project}.{DATASET}.{name}`"


def _build_fallback_data() -> dict[str, pd.DataFrame]:
    """Deterministic fallback snapshot matching AtmoSync schema when BigQuery is unavailable."""
    now = datetime.now(timezone.utc)
    latest = pd.DataFrame(
        [
            {
                "container_id": "CONT-A",
                "vessel_mmsi": "111111111",
                "commodity": "avocado",
                "observed_at": now,
                "minutes_since_last_reading": 1,
                "internal_temp_c": 13.13,
                "internal_humidity_pct": 89.7,
                "setpoint_temp_c": 6.0,
                "temp_drift_c": 7.13,
                "spoilage_rate_multiplier": 1.922,
                "avg_spoilage_rate_3h": 1.796,
                "quality_score": 0.830,
                "shelf_life_left_days": 17.4,
                "door_open_readings_1h": 0,
                "status": "CRITICAL",
            },
            {
                "container_id": "CONT-B",
                "vessel_mmsi": "222222222",
                "commodity": "avocado",
                "observed_at": now,
                "minutes_since_last_reading": 1,
                "internal_temp_c": 6.02,
                "internal_humidity_pct": 89.7,
                "setpoint_temp_c": 6.0,
                "temp_drift_c": 0.02,
                "spoilage_rate_multiplier": 1.002,
                "avg_spoilage_rate_3h": 1.001,
                "quality_score": 0.857,
                "shelf_life_left_days": 18.0,
                "door_open_readings_1h": 0,
                "status": "OK",
            },
        ]
    )
    arb = pd.DataFrame(
        [
            {
                "shipment_id": "S-001",
                "container_id": "CONT-A",
                "primary_market": "Seattle",
                "primary_eta_hours": 64.9,
                "primary_quality_at_arrival": 0.60,
                "primary_net_value_usd": 16678.0,
                "secondary_market": "Los Angeles",
                "secondary_eta_hours": 18.2,
                "secondary_quality_at_arrival": 0.76,
                "secondary_net_value_usd": 33215.0,
                "spoilage_arbitrage_usd": 16537.0,
                "recommendation": "REROUTE",
                "computed_at": now,
            },
            {
                "shipment_id": "S-002",
                "container_id": "CONT-B",
                "primary_market": "Seattle",
                "primary_eta_hours": 60.2,
                "primary_quality_at_arrival": 0.74,
                "primary_net_value_usd": 35510.0,
                "secondary_market": "Oakland (San Francisco Bay)",
                "secondary_eta_hours": 28.8,
                "secondary_quality_at_arrival": 0.80,
                "secondary_net_value_usd": 57465.0,
                "spoilage_arbitrage_usd": 21955.0,
                "recommendation": "REROUTE",
                "computed_at": now,
            },
        ]
    )
    vessels = pd.DataFrame(
        [
            {"mmsi": "111111111", "ship_name": "PACIFIC-RUNNER-1", "latitude": 28.5, "longitude": -116.2, "sog_knots": 18.2, "cog_deg": 320.0, "source": "sim", "observed_at": now, "avg_sog_knots_1h": 18.2},
            {"mmsi": "222222222", "ship_name": "PACIFIC-CARRIER-2", "latitude": 30.1, "longitude": -117.8, "sog_knots": 17.8, "cog_deg": 325.0, "source": "sim", "observed_at": now, "avg_sog_knots_1h": 17.8},
        ]
    )
    weather = pd.DataFrame(
        [
            {"container_id": "CONT-A", "vessel_mmsi": "111111111", "latitude": 28.5, "longitude": -116.2, "observed_at": now, "ambient_temp_c": 19.4, "ambient_humidity_pct": 74.0, "wind_speed_kmh": 22.5, "precipitation_mm": 0.0, "wave_height_m": 2.1, "sea_surface_temp_c": 18.2},
            {"container_id": "CONT-B", "vessel_mmsi": "222222222", "latitude": 30.1, "longitude": -117.8, "observed_at": now, "ambient_temp_c": 18.1, "ambient_humidity_pct": 71.0, "wind_speed_kmh": 18.0, "precipitation_mm": 0.0, "wave_height_m": 1.8, "sea_surface_temp_c": 17.5},
        ]
    )
    market = pd.DataFrame(
        [
            {"port_id": "SEA", "price_region": "Seattle", "observed_at": now, "price_per_unit_usd": 1.48, "source": "csv_replay"},
            {"port_id": "OAK", "price_region": "SanFrancisco", "observed_at": now, "price_per_unit_usd": 1.62, "source": "csv_replay"},
            {"port_id": "LAX", "price_region": "LosAngeles", "observed_at": now, "price_per_unit_usd": 1.34, "source": "csv_replay"},
        ]
    )
    rows = []
    for cid, drift in [("CONT-A", 7.13), ("CONT-B", 0.02)]:
        for i in range(96):
            ts = now - timedelta(minutes=15 * (95 - i))
            progress = i / 95.0
            door = i in (22, 58)
            temp = 6.0 + (drift * max(0.0, (progress - 0.35) / 0.65) if cid == "CONT-A" else drift) + (1.4 if door else 0.0)
            rate = max(1.0, 2.5 ** ((temp - 6.0) / 10.0))
            q = max(0.0, 1.0 - (0.04 + 0.13 * progress * (1.3 if cid == "CONT-A" else 1.0)))
            rows.append(
                {
                    "container_id": cid,
                    "vessel_mmsi": "111111111" if cid == "CONT-A" else "222222222",
                    "commodity": "avocado",
                    "observed_at": ts,
                    "internal_temp_c": round(temp, 2),
                    "internal_humidity_pct": 89.7 if not door else 81.5,
                    "setpoint_temp_c": 6.0,
                    "door_open": door,
                    "spoilage_rate_multiplier": round(rate, 3),
                    "base_shelf_life_days": 21,
                    "quality_score": round(q, 4),
                }
            )
    return {
        "latest": latest,
        "arb": arb,
        "vessels": vessels,
        "weather": weather,
        "market": market,
        "hist": pd.DataFrame(rows),
        "source_mode": "Offline Simulation Snapshot",
    }


def load_dashboard_data() -> dict[str, Any]:
    try:
        latest = _query_bq(f"select * from {_table('fct_container_latest')} order by container_id")
        arb = _query_bq(f"select * from {_table('fct_spoilage_arbitrage')} order by spoilage_arbitrage_usd desc")
        vessels = _query_bq(f"select * from {_table('fct_vessel_latest')}")
        weather = _query_bq(f"select * from {_table('fct_route_weather_latest')}")
        market = _query_bq(f"select * from {_table('fct_market_latest')}")
        hist = _query_bq(
            f"""
            with bounds as (
                select max(observed_at) as max_obs from {_table('fct_container_spoilage')}
            )
            select
                s.container_id, s.vessel_mmsi, s.commodity, s.observed_at,
                s.internal_temp_c, s.internal_humidity_pct, s.setpoint_temp_c,
                s.door_open, s.spoilage_rate_multiplier, s.base_shelf_life_days,
                s.quality_score
            from {_table('fct_container_spoilage')} s
            cross join bounds b
            where s.observed_at >= timestamp_sub(b.max_obs, interval 240 hour)
            order by s.observed_at
            """
        )
        if latest.empty or hist.empty:
            return _build_fallback_data()
        return {
            "latest": latest,
            "arb": arb,
            "vessels": vessels,
            "weather": weather,
            "market": market,
            "hist": hist,
            "source_mode": "Live BigQuery Warehouse",
        }
    except Exception:
        return _build_fallback_data()


# ---------------------------------------------------------------------------
# Power BI Corporate CSS Styling
# ---------------------------------------------------------------------------
def inject_bi_css(active_page: str, time_window: str) -> None:
    st.markdown(
        f"""
        <style>
        .stApp {{
            background-color: {PALETTE['bg_canvas']};
            color: {PALETTE['text_primary']};
            font-family: "Segoe UI", "Inter", -apple-system, BlinkMacSystemFont, sans-serif;
        }}
        .block-container {{
            padding-top: 0.9rem !important;
            padding-bottom: 1.2rem !important;
            padding-left: 1.4rem !important;
            padding-right: 1.4rem !important;
            max-width: 1540px !important;
        }}
        header[data-testid="stHeader"] {{
            background: transparent;
            height: 2.0rem;
        }}
        div[data-testid="stVerticalBlockBorderWrapper"] {{
            background-color: {PALETTE['card_bg']};
            border: 1px solid {PALETTE['border']} !important;
            border-radius: 12px !important;
            box-shadow: 0 1px 3px rgba(15, 23, 42, 0.04);
        }}

        /* Header Shell */
        .st-key-header_shell {{
            background: #ffffff;
            border: 1.5px solid {PALETTE['border_strong']} !important;
            border-radius: 12px !important;
            padding: 10px 18px !important;
            margin-bottom: 6px !important;
        }}

        /* Left Icon Navigation Rail */
        .st-key-left_rail {{
            background: #ffffff;
            border: 1px solid {PALETTE['border']} !important;
            border-radius: 14px !important;
            padding: 12px 6px !important;
            min-height: 700px;
        }}
        .st-key-left_rail button {{
            width: 44px !important;
            height: 44px !important;
            border-radius: 10px !important;
            border: 1px solid transparent !important;
            background: #ffffff !important;
            color: {PALETTE['charcoal_dark']} !important;
            font-size: 1.15rem !important;
            padding: 0 !important;
            margin: 4px auto !important;
            display: flex !important;
            align-items: center !important;
            justify-content: center !important;
            box-shadow: none !important;
        }}
        .st-key-left_rail button:hover {{
            background: {PALETTE['footer_bg']} !important;
            border-color: {PALETTE['border']} !important;
        }}
        .st-key-nav_overview button {{
            background: {PALETTE['peach_bg'] if active_page == 'overview' else '#ffffff'} !important;
            border: {'1.5px solid #52525b' if active_page == 'overview' else '1px solid #e4e4e7'} !important;
            box-shadow: {'0 1px 3px rgba(0,0,0,0.08)' if active_page == 'overview' else 'none'} !important;
        }}
        .st-key-nav_arbitrage button {{
            background: {PALETTE['peach_bg'] if active_page == 'arbitrage' else '#ffffff'} !important;
            border: {'1.5px solid #52525b' if active_page == 'arbitrage' else '1px solid #e4e4e7'} !important;
            box-shadow: {'0 1px 3px rgba(0,0,0,0.08)' if active_page == 'arbitrage' else 'none'} !important;
        }}

        /* Segmented Horizon Buttons (24H / ALL) */
        .st-key-win_24h button {{
            background: {PALETTE['charcoal'] if time_window == '24H' else '#ffffff'} !important;
            color: {'#ffffff' if time_window == '24H' else PALETTE['charcoal_dark']} !important;
            border: 1px solid {PALETTE['border_strong'] if time_window == '24H' else PALETTE['border']} !important;
            border-radius: 6px !important;
            font-weight: 600 !important;
            font-size: 0.84rem !important;
            height: 38px !important;
        }}
        .st-key-win_all button {{
            background: {PALETTE['charcoal'] if time_window == 'ALL' else '#ffffff'} !important;
            color: {'#ffffff' if time_window == 'ALL' else PALETTE['charcoal_dark']} !important;
            border: 1px solid {PALETTE['border_strong'] if time_window == 'ALL' else PALETTE['border']} !important;
            border-radius: 6px !important;
            font-weight: 600 !important;
            font-size: 0.84rem !important;
            height: 38px !important;
        }}
        .st-key-reset_btn button {{
            background: #ffffff !important;
            border: 1px solid {PALETTE['border']} !important;
            border-radius: 8px !important;
            color: {PALETTE['charcoal_dark']} !important;
            font-size: 1.05rem !important;
            height: 38px !important;
            width: 42px !important;
            padding: 0 !important;
        }}
        .st-key-reset_btn button:hover {{
            background: {PALETTE['peach_bg']} !important;
            border-color: {PALETTE['charcoal']} !important;
        }}

        /* Power BI KPI Cards */
        .kpi-card-html {{
            background: #ffffff;
            border: 1px solid {PALETTE['border']};
            border-radius: 8px;
            overflow: hidden;
            height: 110px;
            display: flex;
            flex-direction: column;
            justify-content: space-between;
        }}
        .kpi-card-html.active {{
            border: 2px solid {PALETTE['border_strong']};
            box-shadow: 0 2px 6px rgba(0, 0, 0, 0.06);
        }}
        .kpi-top {{
            padding: 8px 10px 4px 10px;
            display: flex;
            flex-direction: column;
            align-items: center;
            position: relative;
        }}
        .kpi-icon {{
            position: absolute;
            top: 7px;
            left: 9px;
            font-size: 0.85rem;
            opacity: 0.82;
        }}
        .kpi-title {{
            font-size: 0.80rem;
            font-weight: 500;
            color: {PALETTE['text_muted']};
            text-align: center;
            margin-top: 2px;
        }}
        .kpi-main-val {{
            font-size: 1.24rem;
            font-weight: 700;
            color: {PALETTE['text_primary']};
            line-height: 1.2;
            margin-top: 3px;
        }}
        .kpi-footer {{
            background: {PALETTE['footer_bg']};
            border-top: 1px solid #e4e4e7;
            padding: 5px 8px;
            text-align: center;
            font-size: 0.75rem;
            color: {PALETTE['text_primary']};
            font-weight: 500;
        }}

        /* Owner Reroute Alert Strip */
        .alert-banner {{
            border-radius: 10px;
            padding: 10px 14px;
            margin-bottom: 6px;
            display: flex;
            align-items: center;
            justify-content: space-between;
            flex-wrap: wrap;
            gap: 10px;
        }}
        .alert-banner.reroute {{
            background: #fef2f2;
            border: 1px solid #fecaca;
            border-left: 5px solid #dc2626;
        }}
        .alert-banner.ok {{
            background: #f0fdf4;
            border: 1px solid #bbf7d0;
            border-left: 5px solid #16a34a;
        }}
        .alert-pill {{
            background: #595959;
            color: #ffffff;
            padding: 4px 10px;
            border-radius: 999px;
            font-size: 0.74rem;
            font-weight: 600;
            white-space: nowrap;
        }}
        .alert-pill.gain {{
            background: #16a34a;
        }}

        /* Compact Container & Marine Tiles */
        .mini-tile {{
            background: #fafafa;
            border: 1px solid #e4e4e7;
            border-radius: 8px;
            padding: 8px 10px;
        }}
        .mini-tile-label {{
            font-size: 0.72rem;
            color: {PALETTE['text_muted']};
            font-weight: 500;
        }}
        .mini-tile-val {{
            font-size: 1.05rem;
            font-weight: 700;
            color: {PALETTE['text_primary']};
            margin-top: 2px;
        }}
        .mini-tile-sub {{
            font-size: 0.71rem;
            color: {PALETTE['text_muted']};
            margin-top: 2px;
        }}

        /* Popover Buttons (ⓘ) */
        div[data-testid="stPopover"] button {{
            border-radius: 999px !important;
            border: 1px solid {PALETTE['border']} !important;
            background: #ffffff !important;
            color: {PALETTE['charcoal']} !important;
            font-size: 0.78rem !important;
            padding: 2px 8px !important;
            min-height: 26px !important;
            height: 26px !important;
        }}
        div[data-testid="stPopover"] button:hover {{
            background: {PALETTE['peach_bg']} !important;
            border-color: {PALETTE['charcoal']} !important;
        }}

        /* Typography */
        .panel-title {{
            font-size: 0.94rem;
            font-weight: 600;
            color: {PALETTE['charcoal_dark']};
            margin: 0;
            line-height: 1.25;
        }}
        .panel-subtitle {{
            font-size: 0.75rem;
            color: {PALETTE['text_muted']};
            margin: 2px 0 8px 0;
        }}
        .header-title {{
            font-size: 1.32rem;
            font-weight: 700;
            color: #18181b;
            letter-spacing: -0.01em;
            margin: 0;
        }}
        .header-quote {{
            font-weight: 400;
            font-style: italic;
            color: #3f3f46;
        }}
        .header-commentary {{
            font-size: 0.79rem;
            font-style: italic;
            color: #52525b;
            margin-top: 2px;
        }}

        /* Hierarchical Arbitrage Matrix Table (Power BI Inline Bars) */
        .matrix-wrap {{
            width: 100%;
            border-collapse: collapse;
            font-size: 0.81rem;
            margin-top: 4px;
        }}
        .matrix-wrap th {{
            text-align: left;
            color: {PALETTE['text_muted']};
            font-weight: 600;
            font-size: 0.75rem;
            padding: 6px 8px;
            border-bottom: 1.5px solid {PALETTE['border']};
        }}
        .matrix-wrap th.num, .matrix-wrap td.num {{
            text-align: right;
        }}
        .matrix-group-row {{
            background-color: #fafafa;
            border-bottom: 1px solid #ececef;
            font-weight: 600;
            color: #27272a;
        }}
        .matrix-sub-row {{
            border-bottom: 1px solid #f4f4f5;
            color: #3f3f46;
        }}
        .matrix-wrap td {{
            padding: 7px 8px;
            vertical-align: middle;
        }}
        .bar-cell {{
            position: relative;
            background: #f4f4f5;
            border-radius: 3px;
            height: 22px;
            overflow: hidden;
            display: flex;
            align-items: center;
            justify-content: flex-end;
            padding-right: 6px;
        }}
        .bar-fill {{
            position: absolute;
            left: 0;
            top: 0;
            bottom: 0;
            background: #d4d4d8;
            z-index: 1;
        }}
        .bar-fill.peach {{
            background: {PALETTE['peach']};
        }}
        .bar-fill.charcoal {{
            background: #a1a1aa;
        }}
        .bar-label {{
            position: relative;
            z-index: 2;
            font-weight: 600;
            font-size: 0.77rem;
            color: #18181b;
        }}
        .pill-badge {{
            display: inline-block;
            padding: 2px 8px;
            border-radius: 999px;
            font-size: 0.70rem;
            font-weight: 600;
        }}
        .pill-reroute {{
            background: #fee2e2;
            color: #991b1b;
            border: 1px solid #fecaca;
        }}
        .pill-ok {{
            background: #dcfce7;
            color: #166534;
            border: 1px solid #bbf7d0;
        }}
        .pill-peach {{
            background: {PALETTE['peach_bg']};
            color: #7c2d12;
            border: 1px solid {PALETTE['peach']};
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# UI Components & Domain Charts
# ---------------------------------------------------------------------------
def _kpi_card_html(
    icon: str,
    title: str,
    main_val: str,
    delta_text: str,
    delta_color: str,
    arrow: str,
    highlight: bool = False,
) -> str:
    cls = "kpi-card-html active" if highlight else "kpi-card-html"
    arrow_html = f'<span style="color:{delta_color}; font-weight:700;">{arrow}</span>' if arrow else ""
    return f"""
    <div class="{cls}">
        <div class="kpi-top">
            <span class="kpi-icon">{icon}</span>
            <div class="kpi-title">{title}</div>
            <div class="kpi-main-val">{main_val}</div>
        </div>
        <div class="kpi-footer">
            {delta_text} {arrow_html}
        </div>
    </div>
    """


def _render_owner_reroute_alerts(arb_f: pd.DataFrame) -> None:
    """Prominent Power BI-styled sell-destination & reroute alerts for the owner."""
    if arb_f.empty:
        return
    reroutes = arb_f[arb_f["recommendation"] == "REROUTE"]
    if reroutes.empty:
        st.markdown(
            """
            <div class="alert-banner ok">
                <div>
                    <strong style="color:#166534;">✅ Fleet Optimal — No Reroute Needed</strong>
                    <span style="color:#3f3f46; font-size:0.84rem; margin-left:8px;">
                        All containers are holding setpoint and scheduled primary markets maximize net profit.
                    </span>
                </div>
                <span class="alert-pill" style="background:#16a34a;">CONTINUE ROUTE</span>
            </div>
            """,
            unsafe_allow_html=True,
        )
        return

    for _, r in reroutes.iterrows():
        q_gain_pct = (float(r["secondary_quality_at_arrival"]) - float(r["primary_quality_at_arrival"])) * 100.0
        st.markdown(
            f"""
            <div class="alert-banner reroute">
                <div style="font-size:0.84rem; color:#27272a;">
                    <strong style="color:#991b1b;">🚨 SELL-MARKET ALERT ({r['container_id']}):</strong>
                    Divert from <strong>{r['primary_market']}</strong> ({r['primary_eta_hours']:.1f}h ETA, Q {r['primary_quality_at_arrival']:.2f})
                    ➔ sell at <strong>{r['secondary_market']}</strong> ({r['secondary_eta_hours']:.1f}h ETA, Q {r['secondary_quality_at_arrival']:.2f}).
                </div>
                <div style="display:flex; gap:6px; align-items:center;">
                    <span class="alert-pill">+{q_gain_pct:.0f}% Arrival Quality</span>
                    <span class="alert-pill gain">Save +${float(r['spoilage_arbitrage_usd']):,.0f}</span>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )


def _build_temp_door_chart(hist_f: pd.DataFrame) -> alt.Chart:
    """Internal temperature curves vs 6.0°C setpoint with red markers on actual door-open events."""
    df = hist_f.copy()
    df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True)
    df["door_open"] = df["door_open"].fillna(False).astype(bool)

    c_scale = alt.Scale(domain=["CONT-A", "CONT-B"], range=[PALETTE["charcoal"], PALETTE["slate_mid"]])

    temp_line = (
        alt.Chart(df)
        .mark_line(strokeWidth=2.5)
        .encode(
            x=alt.X("observed_at:T", title=None, axis=alt.Axis(labelColor="#52525b")),
            y=alt.Y("internal_temp_c:Q", title="Internal Temperature (°C)", scale=alt.Scale(zero=False)),
            color=alt.Color("container_id:N", scale=c_scale, legend=alt.Legend(title=None, orient="top-left")),
            tooltip=[
                alt.Tooltip("container_id:N", title="Container"),
                alt.Tooltip("observed_at:T", title="UTC Time"),
                alt.Tooltip("internal_temp_c:Q", title="Temp (°C)", format=".2f"),
                alt.Tooltip("setpoint_temp_c:Q", title="Setpoint (°C)", format=".1f"),
            ],
        )
    )
    setpoint = (
        alt.Chart(df)
        .mark_line(strokeDash=[5, 4], color="#b45309", strokeWidth=1.4, opacity=0.75)
        .encode(x="observed_at:T", y="setpoint_temp_c:Q")
    )
    doors = (
        alt.Chart(df[df["door_open"]])
        .mark_point(color=PALETTE["red"], size=70, filled=True)
        .encode(
            x="observed_at:T",
            y="internal_temp_c:Q",
            tooltip=[
                alt.Tooltip("container_id:N", title="Door Opened"),
                alt.Tooltip("observed_at:T", title="Event Time"),
                alt.Tooltip("internal_temp_c:Q", title="Spike Temp (°C)", format=".2f"),
            ],
        )
    )
    return (
        (setpoint + temp_line + doors)
        .properties(height=250)
        .configure_view(strokeWidth=0)
        .configure_axis(gridColor="#f1f5f9", domain=False)
    )


def _build_humidity_quality_charts(hist_f: pd.DataFrame) -> tuple[alt.Chart, alt.Chart]:
    """Humidity curve with ideal 85-95% RH band + Q10 Spoilage Quality Score curve."""
    df = hist_f.copy()
    df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True)
    df["quality_pct"] = df["quality_score"] * 100.0
    c_scale = alt.Scale(domain=["CONT-A", "CONT-B"], range=[PALETTE["charcoal"], PALETTE["slate_mid"]])

    # Humidity with soft peach ideal 85-95% band
    band_df = pd.DataFrame(
        [{"x1": df["observed_at"].min(), "x2": df["observed_at"].max(), "y1": 85.0, "y2": 95.0}]
    )
    rh_band = (
        alt.Chart(band_df)
        .mark_rect(color=PALETTE["peach"], opacity=0.35)
        .encode(x="x1:T", x2="x2:T", y="y1:Q", y2="y2:Q")
    )
    rh_line = (
        alt.Chart(df)
        .mark_line(strokeWidth=2.2)
        .encode(
            x=alt.X("observed_at:T", title=None),
            y=alt.Y("internal_humidity_pct:Q", title="Humidity (% RH)", scale=alt.Scale(domain=[70, 100])),
            color=alt.Color("container_id:N", scale=c_scale, legend=None),
            tooltip=[
                alt.Tooltip("container_id:N", title="Container"),
                alt.Tooltip("observed_at:T", title="UTC Time"),
                alt.Tooltip("internal_humidity_pct:Q", title="Humidity (%)", format=".1f"),
            ],
        )
    )
    rh_chart = (
        (rh_band + rh_line)
        .properties(height=135)
        .configure_view(strokeWidth=0)
        .configure_axis(gridColor="#f1f5f9", domain=False)
    )

    # Quality degradation curve with 80% Grade-A cutoff
    q_line = (
        alt.Chart(df)
        .mark_line(strokeWidth=2.3)
        .encode(
            x=alt.X("observed_at:T", title=None),
            y=alt.Y("quality_pct:Q", title="Cargo Quality (%)", scale=alt.Scale(zero=False)),
            color=alt.Color("container_id:N", scale=c_scale, legend=alt.Legend(title=None, orient="bottom-left")),
            tooltip=[
                alt.Tooltip("container_id:N", title="Container"),
                alt.Tooltip("observed_at:T", title="UTC Time"),
                alt.Tooltip("quality_pct:Q", title="Quality (%)", format=".1f"),
                alt.Tooltip("spoilage_rate_multiplier:Q", title="Q₁₀ Multiplier", format=".2f"),
            ],
        )
    )
    grade_a = (
        alt.Chart(pd.DataFrame({"y": [80.0]}))
        .mark_rule(strokeDash=[4, 4], color="#d97706", strokeWidth=1.3)
        .encode(y="y:Q")
    )
    q_chart = (
        (grade_a + q_line)
        .properties(height=145)
        .configure_view(strokeWidth=0)
        .configure_axis(gridColor="#f1f5f9", domain=False)
    )
    return rh_chart, q_chart


def _render_fleet_map(vessels_f: pd.DataFrame, latest_f: pd.DataFrame) -> None:
    """Clean light grayscale PyDeck map showing live ship positions & US destination ports."""
    ship_df = vessels_f.copy()
    if not latest_f.empty:
        ship_df = ship_df.merge(
            latest_f[["vessel_mmsi", "container_id", "status", "internal_temp_c", "quality_score"]],
            left_on="mmsi",
            right_on="vessel_mmsi",
            how="left",
        )
    else:
        ship_df["container_id"] = ship_df["ship_name"]
        ship_df["status"] = "OK"
        ship_df["internal_temp_c"] = 6.0
        ship_df["quality_score"] = 0.85

    ship_df["color"] = ship_df["status"].apply(
        lambda s: [220, 38, 38, 225] if s == "CRITICAL" else ([217, 119, 6, 225] if s == "WARNING" else [89, 89, 89, 225])
    )
    ship_df["label"] = ship_df.apply(lambda r: f"{r['container_id']} ({r['internal_temp_c']:.1f}°C)", axis=1)
    ship_df["tooltip_info"] = ship_df.apply(
        lambda r: f"Vessel: {r['ship_name']} | Container: {r['container_id']} | Speed: {r['sog_knots']:.1f} kn | Temp: {r['internal_temp_c']:.1f}°C | Status: {r['status']}",
        axis=1,
    )

    ports_df = PORTS_REF.copy()
    ports_df["tooltip_info"] = ports_df.apply(lambda r: f"Port: {r['port_name']} ({r['role']})", axis=1)

    ship_layer = pdk.Layer(
        "ScatterplotLayer",
        data=ship_df,
        get_position="[longitude, latitude]",
        get_color="color",
        get_radius=140000,
        pickable=True,
        stroked=True,
        get_line_color=[255, 255, 255, 235],
        line_width_min_pixels=2,
    )
    port_layer = pdk.Layer(
        "ScatterplotLayer",
        data=ports_df,
        get_position="[lon, lat]",
        get_color=[89, 89, 89, 175],
        get_radius=95000,
        pickable=True,
    )
    text_layer = pdk.Layer(
        "TextLayer",
        data=ship_df,
        get_position="[longitude, latitude]",
        get_text="label",
        get_color=[255, 255, 255, 255],
        get_background_color=[82, 82, 91, 215],
        background=True,
        background_padding=[6, 3, 6, 3],
        get_size=12,
        get_pixel_offset=[0, -24],
    )
    port_text_layer = pdk.Layer(
        "TextLayer",
        data=ports_df,
        get_position="[lon, lat]",
        get_text="port_id",
        get_color=[39, 39, 42, 240],
        get_size=11,
        get_pixel_offset=[18, 0],
    )

    deck = pdk.Deck(
        layers=[port_layer, ship_layer, text_layer, port_text_layer],
        initial_view_state=pdk.ViewState(latitude=32.5, longitude=-115.5, zoom=3.35, pitch=0),
        map_style="https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
        tooltip={"text": "{tooltip_info}"},
    )
    st.pydeck_chart(deck, use_container_width=True, height=265)


def _render_arbitrage_matrix_html(arb_f: pd.DataFrame, latest_f: pd.DataFrame) -> str:
    """Power BI hierarchical matrix with inline gray/peach value bars for sell-region comparison."""
    if arb_f.empty:
        return "<p style='color:#71717a; font-size:0.85rem;'>No arbitrage records for the selected filter.</p>"

    max_val = max(
        float(arb_f["primary_net_value_usd"].max()),
        float(arb_f["secondary_net_value_usd"].max()),
        1.0,
    )

    rows_html = []
    for _, r in arb_f.iterrows():
        cid = r["container_id"]
        sid = r["shipment_id"]
        rec = r["recommendation"]
        pill = '<span class="pill-badge pill-reroute">REROUTE</span>' if rec == "REROUTE" else '<span class="pill-badge pill-ok">CONTINUE</span>'
        c_row = latest_f[latest_f["container_id"] == cid]
        status_txt = c_row.iloc[0]["status"] if not c_row.empty else "OK"

        p_pct = min(100.0, max(4.0, (float(r["primary_net_value_usd"]) / max_val) * 100.0))
        s_pct = min(100.0, max(4.0, (float(r["secondary_net_value_usd"]) / max_val) * 100.0))
        gain_pct = min(100.0, max(4.0, (abs(float(r["spoilage_arbitrage_usd"])) / max_val) * 100.0))

        rows_html.append(
            f"""
            <tr class="matrix-group-row">
                <td colspan="2">⊟ {sid} · {cid} <span style="color:#71717a; font-weight:400;">({status_txt})</span></td>
                <td class="num">{pill}</td>
                <td class="num" style="color:#16a34a;">+${float(r['spoilage_arbitrage_usd']):,.0f}</td>
            </tr>
            <tr class="matrix-sub-row">
                <td style="padding-left:22px;">Primary Port</td>
                <td>{r['primary_market']} <span style="color:#71717a;">({r['primary_eta_hours']:.1f}h)</span></td>
                <td class="num">{float(r['primary_quality_at_arrival'])*100:.0f}%</td>
                <td>
                    <div class="bar-cell">
                        <div class="bar-fill" style="width:{p_pct:.1f}%;"></div>
                        <span class="bar-label">${float(r['primary_net_value_usd']):,.0f}</span>
                    </div>
                </td>
            </tr>
            <tr class="matrix-sub-row">
                <td style="padding-left:22px;">Reroute Port</td>
                <td>{r['secondary_market']} <span style="color:#71717a;">({r['secondary_eta_hours']:.1f}h)</span></td>
                <td class="num">{float(r['secondary_quality_at_arrival'])*100:.0f}%</td>
                <td>
                    <div class="bar-cell">
                        <div class="bar-fill charcoal" style="width:{s_pct:.1f}%;"></div>
                        <span class="bar-label">${float(r['secondary_net_value_usd']):,.0f}</span>
                    </div>
                </td>
            </tr>
            <tr class="matrix-sub-row">
                <td style="padding-left:22px;">Saved Margin</td>
                <td><span class="pill-badge pill-peach">Arbitrage Delta</span></td>
                <td class="num">+{(float(r['secondary_quality_at_arrival'])-float(r['primary_quality_at_arrival']))*100:.0f}%</td>
                <td>
                    <div class="bar-cell">
                        <div class="bar-fill peach" style="width:{gain_pct:.1f}%;"></div>
                        <span class="bar-label">+${float(r['spoilage_arbitrage_usd']):,.0f}</span>
                    </div>
                </td>
            </tr>
            """
        )

    return " ".join(
        line.strip()
        for line in f"""
        <table class="matrix-wrap">
            <thead>
                <tr>
                    <th>Shipment / Route</th>
                    <th>Destination Port (ETA)</th>
                    <th class="num">Arrival Q</th>
                    <th class="num" style="width:180px;">Net Value / Gain</th>
                </tr>
            </thead>
            <tbody>
                {''.join(rows_html)}
            </tbody>
        </table>
        """.splitlines()
        if line.strip()
    )


def _build_route_value_bar_chart(arb_f: pd.DataFrame) -> alt.Chart:
    """Grouped horizontal bars comparing Primary vs Secondary Net Revenue ($) per container."""
    melted = pd.concat(
        [
            arb_f[["container_id", "primary_market", "primary_net_value_usd"]].rename(
                columns={"primary_market": "port", "primary_net_value_usd": "net_usd"}
            ).assign(route_type="Primary Market"),
            arb_f[["container_id", "secondary_market", "secondary_net_value_usd"]].rename(
                columns={"secondary_market": "port", "secondary_net_value_usd": "net_usd"}
            ).assign(route_type="Reroute Target"),
        ],
        ignore_index=True,
    )
    melted["val_lbl"] = melted["net_usd"].apply(lambda v: f"${float(v):,.0f}")
    max_usd = float(melted["net_usd"].max()) if not melted.empty else 50000.0
    c_scale = alt.Scale(domain=["Primary Market", "Reroute Target"], range=[PALETTE["gray_light"], PALETTE["charcoal"]])

    bars = (
        alt.Chart(melted)
        .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, size=20)
        .encode(
            y=alt.Y("container_id:N", title=None, axis=alt.Axis(labelFontWeight="bold", labelColor="#27272a")),
            yOffset=alt.YOffset("route_type:N"),
            x=alt.X(
                "net_usd:Q",
                title="Projected Net Cargo Value (USD)",
                scale=alt.Scale(domain=[0, max_usd * 1.24]),
            ),
            color=alt.Color("route_type:N", scale=c_scale, legend=alt.Legend(title=None, orient="top-left")),
            tooltip=[
                alt.Tooltip("container_id:N", title="Container"),
                alt.Tooltip("route_type:N", title="Option"),
                alt.Tooltip("port:N", title="Port"),
                alt.Tooltip("net_usd:Q", title="Net Value ($)", format="$,.0f"),
            ],
        )
    )
    labels = (
        alt.Chart(melted)
        .mark_text(align="left", dx=5, fontSize=11, fontWeight="bold", color="#27272a")
        .encode(
            y=alt.Y("container_id:N"),
            yOffset=alt.YOffset("route_type:N"),
            x=alt.X("net_usd:Q"),
            text="val_lbl:N",
        )
    )
    return (
        (bars + labels)
        .properties(height=185)
        .configure_view(strokeWidth=0)
        .configure_axis(gridColor="#f1f5f9", domain=False)
    )


def _build_spoilage_scatter_chart(hist_f: pd.DataFrame) -> alt.Chart:
    """Thermal Drift vs Cargo Quality scatter with SLA boundary (+1.5°C) and Grade-A threshold (80%)."""
    df = hist_f.copy()
    df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True)
    df["temp_drift_c"] = (df["internal_temp_c"] - df["setpoint_temp_c"]).round(2)
    df["quality_pct"] = (df["quality_score"] * 100.0).round(2)
    df["door_open"] = df["door_open"].fillna(False).astype(bool)

    def zone_label(r: pd.Series) -> str:
        if r["door_open"]:
            return "Door Open Event"
        if r["temp_drift_c"] > 3.0 or r["quality_pct"] < 60.0:
            return "Critical Drift Zone"
        if r["temp_drift_c"] > 1.5:
            return "Warning Buffer"
        return "Nominal SLA Zone"

    df["zone"] = df.apply(zone_label, axis=1)
    zone_scale = alt.Scale(
        domain=["Nominal SLA Zone", "Warning Buffer", "Critical Drift Zone", "Door Open Event"],
        range=[PALETTE["slate_mid"], PALETTE["peach"], PALETTE["charcoal"], PALETTE["red"]],
    )

    points = (
        alt.Chart(df)
        .mark_circle(size=55, opacity=0.8)
        .encode(
            x=alt.X("temp_drift_c:Q", title="Thermal Drift vs Setpoint (°C)"),
            y=alt.Y("quality_pct:Q", title="Cargo Quality Score (%)", scale=alt.Scale(zero=False)),
            color=alt.Color("zone:N", scale=zone_scale, legend=alt.Legend(title=None, orient="top")),
            tooltip=[
                alt.Tooltip("container_id:N", title="Container"),
                alt.Tooltip("observed_at:T", title="UTC Time"),
                alt.Tooltip("temp_drift_c:Q", title="Temp Drift (°C)"),
                alt.Tooltip("quality_pct:Q", title="Quality (%)"),
                alt.Tooltip("spoilage_rate_multiplier:Q", title="Q₁₀ Rate"),
            ],
        )
    )
    sla_rule = alt.Chart(pd.DataFrame({"x": [1.5]})).mark_rule(strokeDash=[5, 4], color="#71717a", strokeWidth=1.4).encode(x="x:Q")
    grade_rule = alt.Chart(pd.DataFrame({"y": [80.0]})).mark_rule(strokeDash=[4, 4], color="#d97706", strokeWidth=1.3).encode(y="y:Q")
    return (points + sla_rule + grade_rule).properties(height=275).configure_view(strokeWidth=0).configure_axis(gridColor="#f1f5f9", domain=False)


# ---------------------------------------------------------------------------
# Main Render Entrypoint
# ---------------------------------------------------------------------------
def render_atmosync_bi_dashboard() -> None:
    st.session_state.setdefault("bi_page", "overview")
    st.session_state.setdefault("bi_container", "All")
    st.session_state.setdefault("bi_window", "24H")

    data = load_dashboard_data()
    latest = data["latest"]
    arb = data["arb"]
    vessels = data["vessels"]
    weather = data["weather"]
    market = data["market"]
    hist = data["hist"]

    sel_container = st.session_state["bi_container"]
    sel_window = st.session_state["bi_window"]

    if sel_container != "All":
        latest_f = latest[latest["container_id"] == sel_container].copy()
        arb_f = arb[arb["container_id"] == sel_container].copy()
        weather_f = weather[weather["container_id"] == sel_container].copy()
        hist_f = hist[hist["container_id"] == sel_container].copy()
        mmsi_list = latest_f["vessel_mmsi"].astype(str).tolist()
        vessels_f = vessels[vessels["mmsi"].astype(str).isin(mmsi_list)].copy()
    else:
        latest_f = latest.copy()
        arb_f = arb.copy()
        weather_f = weather.copy()
        hist_f = hist.copy()
        vessels_f = vessels.copy()

    hist_f["observed_at"] = pd.to_datetime(hist_f["observed_at"], utc=True)
    if sel_window == "24H" and not hist_f.empty:
        max_ts = hist_f["observed_at"].max()
        hist_f = hist_f[hist_f["observed_at"] >= (max_ts - pd.Timedelta(hours=24))].copy()

    inject_bi_css(active_page=st.session_state["bi_page"], time_window=sel_window)

    # Aggregate Fleet Metrics
    avg_temp = float(latest_f["internal_temp_c"].mean()) if not latest_f.empty else 0.0
    avg_drift = float(latest_f["temp_drift_c"].mean()) if not latest_f.empty else 0.0
    avg_rh = float(latest_f["internal_humidity_pct"].mean()) if not latest_f.empty else 0.0
    avg_quality = float(latest_f["quality_score"].mean()) * 100.0 if not latest_f.empty else 0.0
    avg_shelf = float(latest_f["shelf_life_left_days"].mean()) if not latest_f.empty else 0.0
    avg_spoil_rate = float(latest_f["spoilage_rate_multiplier"].mean()) if not latest_f.empty else 1.0
    door_events_window = int(hist_f["door_open"].fillna(False).sum()) if not hist_f.empty else 0

    total_arb = float(arb_f["spoilage_arbitrage_usd"].sum()) if not arb_f.empty else 0.0
    total_primary_val = float(arb_f["primary_net_value_usd"].sum()) if not arb_f.empty else 1.0
    arb_uplift_pct = (total_arb / max(1.0, total_primary_val)) * 100.0
    reroute_cnt = int((arb_f["recommendation"] == "REROUTE").sum()) if not arb_f.empty else 0

    avg_wave = float(weather_f["wave_height_m"].mean()) if not weather_f.empty else 0.0
    avg_sog = float(vessels_f["sog_knots"].mean()) if not vessels_f.empty else 0.0
    nominal_cnt = int((latest_f["status"] == "OK").sum()) if not latest_f.empty else 0
    sla_compliance_pct = (nominal_cnt / max(1, len(latest_f))) * 100.0
    avg_primary_q = float(arb_f["primary_quality_at_arrival"].mean()) * 100.0 if not arb_f.empty else 0.0
    avg_sec_q = float(arb_f["secondary_quality_at_arrival"].mean()) * 100.0 if not arb_f.empty else 0.0

    # -----------------------------------------------------------------------
    # TOP HEADER CARD (Power BI Style + Container & Horizon Slicers + Reset)
    # -----------------------------------------------------------------------
    with st.container(border=True, key="header_shell"):
        h_left, h_div, h_slicer1, h_slicer2, h_reset = st.columns([5.4, 0.15, 1.75, 1.7, 0.55], vertical_alignment="center")

        with h_left:
            subtitle_quote = (
                '"How Are Our Containers & Cargo Performing?"'
                if st.session_state["bi_page"] == "overview"
                else '"Which Market Region Maximizes Our Net Profit?"'
            )
            commentary = (
                f"Avg thermal drift {avg_drift:+.2f}°C · {door_events_window} door event(s) in window · "
                f"{reroute_cnt} shipment(s) flagged to save +${total_arb:,.0f} · {data['source_mode']}"
            )
            st.markdown(
                f"""
                <div class="header-title">
                    AtmoSync Spoilage Arbitrage – <span class="header-quote">{subtitle_quote}</span>
                </div>
                <div class="header-commentary">{commentary}</div>
                """,
                unsafe_allow_html=True,
            )

        with h_div:
            st.markdown('<div style="border-left:2px solid #d4d4d8; height:44px; margin:auto;"></div>', unsafe_allow_html=True)

        with h_slicer1:
            containers = ["All"] + sorted(latest["container_id"].unique().tolist())
            new_container = st.selectbox(
                "Container",
                containers,
                index=containers.index(sel_container) if sel_container in containers else 0,
                label_visibility="collapsed",
                key="container_select_widget",
            )
            if new_container != sel_container:
                st.session_state["bi_container"] = new_container
                st.rerun()

        with h_slicer2:
            w1, w2 = st.columns(2, gap="small")
            with w1:
                if st.button("24H", key="win_24h", use_container_width=True):
                    st.session_state["bi_window"] = "24H"
                    st.rerun()
            with w2:
                if st.button("ALL", key="win_all", use_container_width=True):
                    st.session_state["bi_window"] = "ALL"
                    st.rerun()

        with h_reset:
            if st.button("↺", key="reset_btn", help="Clear All Filters"):
                st.session_state["bi_container"] = "All"
                st.session_state["bi_window"] = "24H"
                st.rerun()

    # -----------------------------------------------------------------------
    # MAIN BODY: LEFT ICON RAIL + RIGHT ANALYTICS CANVAS
    # -----------------------------------------------------------------------
    rail_col, main_col = st.columns([0.58, 11.42], gap="medium")

    with rail_col:
        with st.container(border=True, key="left_rail"):
            with st.popover("ⓘ", help="Dashboard Guide & Features"):
                st.markdown("#### 📋 AtmoSync Owner Dashboard")
                st.markdown(
                    """
- **Real-Time Sell Alerts:** Identifies when thermal drift requires diverting cargo to an alternate port.
- **Micro-Climate Telemetry:** Tracks internal container temperature, `85–95%` humidity band, and door-open spikes.
- **Marine & Sea Conditions:** Monitors ocean wave swell, sea surface temp, wind, and ship speed (`SOG`).
- **Spoilage Arbitrage Matrix:** Compares Primary vs Reroute arrival quality and net profit (`USD`).
                    """
                )

            st.markdown("<div style='height:18px;'></div>", unsafe_allow_html=True)

            if st.button("🏠", key="nav_overview", help="Page 1: Container Micro-Climate, Marine Weather & Fleet Map"):
                st.session_state["bi_page"] = "overview"
                st.rerun()

            if st.button("📊", key="nav_arbitrage", help="Page 2: Market Arbitrage, Sell-Region Matrix & SLA Zones"):
                st.session_state["bi_page"] = "arbitrage"
                st.rerun()

            st.markdown("<div style='height:290px;'></div>", unsafe_allow_html=True)

            with st.popover("🧬", help="Click for Q₁₀ Spoilage & Reroute Logic"):
                st.markdown("#### 🧬 Q₁₀ Spoilage & Arbitrage Logic")
                st.markdown(
                    """
- **Arrhenius Thermal Decay:** `Q10 = 2.5`, `T_ref = 6.0 °C`
- **Humidity Penalty:** `1.25×` spoilage acceleration outside `85% – 95% RH`
- **SLA Thresholds:** `> 1.5 °C` drift = Warning, `> 3.0 °C` or `Q < 0.60` = Critical
- **Arbitrage Trigger:** `REROUTE` when `Secondary Net Value − Primary Net Value > $500`
                    """
                )
            st.markdown(
                "<div style='text-align:center; font-size:0.63rem; color:#71717a; line-height:1.1; margin-top:-4px;'>Spoilage<br>Logic</div>",
                unsafe_allow_html=True,
            )

            st.markdown("<div style='height:12px;'></div>", unsafe_allow_html=True)
            if st.button("🔄", key="nav_refresh", help="Refresh BigQuery Data"):
                st.cache_data.clear()
                st.rerun()

    # -----------------------------------------------------------------------
    # RIGHT CANVAS
    # -----------------------------------------------------------------------
    with main_col:
        # ---- 5 Power BI KPI Cards ----
        with st.container(border=True, key="kpi_strip_box"):
            k_cols = st.columns(5, gap="small")

            if st.session_state["bi_page"] == "overview":
                cards = [
                    ("🌡️", "Avg Internal Temp", f"{avg_temp:.2f} °C", f"Vs Setpoint {avg_drift:+.2f}°C", PALETTE["red"] if avg_drift > 1.5 else PALETTE["green"], "▲" if avg_drift > 0 else "▼", False),
                    ("💧", "Internal Humidity", f"{avg_rh:.1f} %", f"Door Events: {door_events_window}×", PALETTE["green"] if 85.0 <= avg_rh <= 95.0 else PALETTE["amber"], "●", False),
                    ("🥑", "Cargo Quality & Life", f"{avg_quality:.1f}%", f"Shelf Life Left: {avg_shelf:.1f} d", PALETTE["green"] if avg_quality >= 80.0 else PALETTE["red"], "▲" if avg_quality >= 80.0 else "▼", False),
                    ("🌊", "Sea Swell & Speed", f"{avg_wave:.1f} m", f"Vessel Speed: {avg_sog:.1f} kn", PALETTE["charcoal"], "●", False),
                ]
            else:
                cards = [
                    ("💰", "Total Arbitrage Saved", f"${total_arb:,.0f}", f"Vs Primary +{arb_uplift_pct:.1f}%", PALETTE["green"], "▲", True),
                    ("📦", "Arrival Quality (Alt)", f"{avg_sec_q:.1f}%", f"Vs Primary +{avg_sec_q - avg_primary_q:.1f}%", PALETTE["green"], "▲", False),
                    ("🧬", "Spoilage Rate (Q₁₀)", f"{avg_spoil_rate:.2f}×", f"Vs Nominal +{(avg_spoil_rate - 1.0)*100:.1f}%", PALETTE["red"] if avg_spoil_rate > 1.25 else PALETTE["green"], "▲" if avg_spoil_rate > 1.0 else "▼", False),
                    ("🎯", "SLA Compliance %", f"{sla_compliance_pct:.0f}%", f"{nominal_cnt} of {len(latest_f)} containers OK", PALETTE["green"] if sla_compliance_pct >= 80 else PALETTE["amber"], "●", False),
                ]

            for col, (ic, tt, mv, dt, dc, ar, hl) in zip(k_cols[:4], cards):
                col.markdown(_kpi_card_html(ic, tt, mv, dt, dc, ar, hl), unsafe_allow_html=True)

            # 5th Card: Owner Sell-Region Alert Indicator
            with k_cols[4]:
                dot = "🔴" if reroute_cnt > 0 else "🟢"
                headline = f"+${total_arb:,.0f}" if reroute_cnt > 0 else "Route Optimal"
                sub = f"{reroute_cnt} Reroute Alert(s)" if reroute_cnt > 0 else "No diversion needed"
                st.markdown(
                    f"""
                    <div class="kpi-card-html {'active' if reroute_cnt > 0 else ''}">
                        <div class="kpi-top">
                            <div class="kpi-title" style="margin-top:4px;">Sell-Market Alert 🔔</div>
                            <div style="font-size:1.12rem; font-weight:700; color:#27272a; margin-top:5px;">
                                {dot} {headline}
                            </div>
                        </div>
                        <div class="kpi-footer">{sub}</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

        st.markdown("<div style='height:4px;'></div>", unsafe_allow_html=True)

        # ---- Prominent Owner Reroute Decision Alerts ----
        _render_owner_reroute_alerts(arb_f)

        # ===================================================================
        # PAGE 1: MICRO-CLIMATE, SEA MOVEMENT & FLEET OVERVIEW
        # ===================================================================
        if st.session_state["bi_page"] == "overview":
            row1_left, row1_right = st.columns([6.1, 4.9], gap="small")

            with row1_left:
                with st.container(border=True, key="p1_temp_card"):
                    h1, i1 = st.columns([9.0, 0.8], vertical_alignment="center")
                    with h1:
                        st.markdown(
                            """
                            <p class="panel-title">Container Internal Temperature & Door-Open Events</p>
                            <p class="panel-subtitle">Dashed Amber = 6.0°C Setpoint · Red Dots = Door Opened Events</p>
                            """,
                            unsafe_allow_html=True,
                        )
                    with i1:
                        with st.popover("ⓘ"):
                            st.markdown(
                                "Tracks real-time/simulated internal cargo temperature from `fct_container_spoilage`. "
                                "Refrigeration drift above `6.0°C` or door-opening thermal spikes accelerate $Q_{10}$ spoilage."
                            )
                    st.altair_chart(_build_temp_door_chart(hist_f), use_container_width=True)

            with row1_right:
                with st.container(border=True, key="p1_map_card"):
                    h2, i2 = st.columns([9.0, 0.8], vertical_alignment="center")
                    with h2:
                        st.markdown(
                            """
                            <p class="panel-title">Live Vessel Positions & US West Coast Markets</p>
                            <p class="panel-subtitle">AIS ship coordinates relative to Manzanillo, LA, Oakland & Seattle</p>
                            """,
                            unsafe_allow_html=True,
                        )
                    with i2:
                        with st.popover("ⓘ"):
                            st.markdown(
                                "Displays ship GPS positions (`fct_vessel_latest`) and port coordinates (`MZO`, `LAX`, `OAK`, `SEA`). "
                                "Red markers indicate containers in `CRITICAL` thermal status."
                            )
                    _render_fleet_map(vessels_f, latest_f)

            row2_left, row2_right = st.columns([5.8, 5.2], gap="small")

            with row2_left:
                with st.container(border=True, key="p1_rh_q_card"):
                    h3, i3 = st.columns([9.0, 0.8], vertical_alignment="center")
                    with h3:
                        st.markdown(
                            """
                            <p class="panel-title">Internal Humidity (% RH) & Q₁₀ Cargo Quality Curve</p>
                            <p class="panel-subtitle">Peach band = Ideal 85–95% RH · Dashed Amber = 80% Grade-A quality threshold</p>
                            """,
                            unsafe_allow_html=True,
                        )
                    with i3:
                        with st.popover("ⓘ"):
                            st.markdown(
                                "Humidity drops outside `85–95% RH` apply a `1.25×` spoilage penalty. Below `80%` quality, "
                                "wholesale avocados drop from Grade-A (`1.0×` price) to Grade-B (`0.7×` price)."
                            )
                    rh_chart, q_chart = _build_humidity_quality_charts(hist_f)
                    st.altair_chart(rh_chart, use_container_width=True)
                    st.altair_chart(q_chart, use_container_width=True)

            with row2_right:
                with st.container(border=True, key="p1_marine_card"):
                    h4, i4 = st.columns([9.0, 0.8], vertical_alignment="center")
                    with h4:
                        st.markdown(
                            """
                            <p class="panel-title">Live Container Status & Outside Sea Movement</p>
                            <p class="panel-subtitle">Per-container micro-climate health paired with Open-Meteo marine weather</p>
                            """,
                            unsafe_allow_html=True,
                        )
                    with i4:
                        with st.popover("ⓘ"):
                            st.markdown(
                                "Combines `fct_container_latest`, `fct_route_weather_latest`, and `fct_vessel_latest` "
                                "to show container health alongside wave swell, sea surface temp, wind, and ship speed."
                            )

                    # Live Container Status Tiles
                    if not latest_f.empty:
                        c_cols = st.columns(len(latest_f), gap="small")
                        for col, (_, cr) in zip(c_cols, latest_f.iterrows()):
                            dot = "🔴" if cr["status"] == "CRITICAL" else ("🟠" if cr["status"] == "WARNING" else "🟢")
                            col.markdown(
                                f"""
                                <div class="mini-tile" style="border-left:4px solid {'#dc2626' if cr['status']=='CRITICAL' else '#16a34a'};">
                                    <div class="mini-tile-label">{dot} <strong>{cr['container_id']}</strong> · {cr['commodity'].title()}</div>
                                    <div class="mini-tile-val">{cr['internal_temp_c']:.1f} °C <span style="font-size:0.78rem; color:#71717a;">({cr['temp_drift_c']:+.1f}°C)</span></div>
                                    <div class="mini-tile-sub">💧 {cr['internal_humidity_pct']:.0f}% RH · Q: {cr['quality_score']:.2f} · Left: {cr['shelf_life_left_days']:.1f}d</div>
                                </div>
                                """,
                                unsafe_allow_html=True,
                            )

                    st.markdown("<div style='height:8px;'></div>", unsafe_allow_html=True)

                    # Outside Sea Conditions & Market Spot Price Tiles
                    if not weather_f.empty:
                        w_avg = weather_f.mean(numeric_only=True)
                        m1, m2, m3, m4 = st.columns(4, gap="small")
                        m1.markdown(
                            f'<div class="mini-tile"><div class="mini-tile-label">Ambient Air</div><div class="mini-tile-val">{w_avg["ambient_temp_c"]:.1f} °C</div><div class="mini-tile-sub">{w_avg["ambient_humidity_pct"]:.0f}% RH</div></div>',
                            unsafe_allow_html=True,
                        )
                        m2.markdown(
                            f'<div class="mini-tile"><div class="mini-tile-label">Wave Swell</div><div class="mini-tile-val">{w_avg["wave_height_m"]:.1f} m</div><div class="mini-tile-sub">Sea Movement</div></div>',
                            unsafe_allow_html=True,
                        )
                        m3.markdown(
                            f'<div class="mini-tile"><div class="mini-tile-label">Sea Surface</div><div class="mini-tile-val">{w_avg["sea_surface_temp_c"]:.1f} °C</div><div class="mini-tile-sub">Ocean Temp</div></div>',
                            unsafe_allow_html=True,
                        )
                        m4.markdown(
                            f'<div class="mini-tile"><div class="mini-tile-label">Wind / Ship</div><div class="mini-tile-val">{w_avg["wind_speed_kmh"]:.0f} km/h</div><div class="mini-tile-sub">{avg_sog:.1f} kn SOG</div></div>',
                            unsafe_allow_html=True,
                        )

                    st.markdown("<div style='height:8px;'></div>", unsafe_allow_html=True)

                    # Quick Market Price Snapshot
                    if not market.empty:
                        st.markdown(
                            "<div style='font-size:0.76rem; font-weight:600; color:#52525b; margin-bottom:4px;'>"
                            "Current Wholesale Avocado Prices by Destination Market (USD / Unit)</div>",
                            unsafe_allow_html=True,
                        )
                        mp_cols = st.columns(len(market), gap="small")
                        for mc, (_, mr) in zip(mp_cols, market.iterrows()):
                            mc.markdown(
                                f"""
                                <div class="mini-tile" style="text-align:center; background:#f7ece5; border-color:#f2d2be;">
                                    <div class="mini-tile-label">{mr['port_id']} · {mr['price_region']}</div>
                                    <div class="mini-tile-val">${float(mr['price_per_unit_usd']):.2f}</div>
                                </div>
                                """,
                                unsafe_allow_html=True,
                            )

        # ===================================================================
        # PAGE 2: ARBITRAGE MATRIX, SELL-REGION ECONOMICS & SLA ZONES
        # ===================================================================
        else:
            p2_left, p2_right = st.columns([5.6, 5.4], gap="small")

            with p2_left:
                with st.container(border=True, key="p2_matrix_card"):
                    mx_head, mx_info = st.columns([9.0, 0.8], vertical_alignment="center")
                    with mx_head:
                        st.markdown(
                            """
                            <p class="panel-title">Sell-Region Arbitrage Matrix by Shipment & Port</p>
                            <p class="panel-subtitle">Comparing Primary vs Reroute arrival quality, ETA & saved margin ($) with inline bars</p>
                            """,
                            unsafe_allow_html=True,
                        )
                    with mx_info:
                        with st.popover("ⓘ"):
                            st.markdown(
                                "Driven by `fct_spoilage_arbitrage`. Evaluates expected cargo quality upon arrival "
                                "(`quality_at_arrival`), wholesale grade multiplier (`1.0×` / `0.7×` / `0.35×`), "
                                "and freight cost to identify which destination yields maximum net value."
                            )
                    st.html(_render_arbitrage_matrix_html(arb_f, latest_f))

            with p2_right:
                with st.container(border=True, key="p2_value_card"):
                    vc_head, vc_info = st.columns([9.0, 0.8], vertical_alignment="center")
                    with vc_head:
                        st.markdown(
                            """
                            <p class="panel-title">Projected Net Cargo Revenue: Primary vs Reroute</p>
                            <p class="panel-subtitle">Charcoal = Recommended Reroute Target · Light Gray = Original Primary Port</p>
                            """,
                            unsafe_allow_html=True,
                        )
                    with vc_info:
                        with st.popover("ⓘ"):
                            st.markdown(
                                "Visualizes net cargo value (`USD`) after freight deduction for sticking to the original "
                                "destination vs diverting to a closer/higher-margin port."
                            )
                    if not arb_f.empty:
                        st.altair_chart(_build_route_value_bar_chart(arb_f), use_container_width=True)

                    if not market.empty:
                        st.markdown(
                            "<div style='font-size:0.76rem; font-weight:600; color:#52525b; margin:6px 0 4px 0;'>"
                            "Spot Market Reference Prices (USD / Avocado Unit)</div>",
                            unsafe_allow_html=True,
                        )
                        m_cols = st.columns(len(market), gap="small")
                        for mc, (_, mr) in zip(m_cols, market.iterrows()):
                            mc.markdown(
                                f"""
                                <div class="mini-tile" style="text-align:center;">
                                    <div class="mini-tile-label">{mr['port_id']} · {mr['price_region']}</div>
                                    <div class="mini-tile-val">${float(mr['price_per_unit_usd']):.2f}</div>
                                </div>
                                """,
                                unsafe_allow_html=True,
                            )

            p2_bot_left, p2_bot_right = st.columns([5.6, 5.4], gap="small")

            with p2_bot_left:
                with st.container(border=True, key="p2_scatter_card"):
                    sc_head, sc_info = st.columns([9.0, 0.8], vertical_alignment="center")
                    with sc_head:
                        st.markdown(
                            """
                            <p class="panel-title">Spoilage Risk Zones — Thermal Drift vs Cargo Quality</p>
                            <p class="panel-subtitle">Dashed rules indicate +1.5°C SLA boundary and 80% Grade-A wholesale cutoff</p>
                            """,
                            unsafe_allow_html=True,
                        )
                    with sc_info:
                        with st.popover("ⓘ"):
                            st.markdown(
                                "Plots every telemetry observation by **Thermal Drift (°C)** vs **Quality Score (%)**, "
                                "highlighting door-open thermal excursions in red."
                            )
                    st.altair_chart(_build_spoilage_scatter_chart(hist_f), use_container_width=True)

            with p2_bot_right:
                with st.container(border=True, key="p2_table_card"):
                    tb_head, tb_info = st.columns([9.0, 0.8], vertical_alignment="center")
                    with tb_head:
                        st.markdown(
                            """
                            <p class="panel-title">Full Arbitrage & Telemetry Decision Table</p>
                            <p class="panel-subtitle">Complete BigQuery mart output (`fct_spoilage_arbitrage`) for owner sign-off</p>
                            """,
                            unsafe_allow_html=True,
                        )
                    with tb_info:
                        with st.popover("ⓘ"):
                            st.markdown("Sortable, downloadable table directly reflecting `weather_analytics.fct_spoilage_arbitrage`.")
                    display_cols = [
                        "shipment_id",
                        "container_id",
                        "primary_market",
                        "primary_eta_hours",
                        "primary_net_value_usd",
                        "secondary_market",
                        "secondary_eta_hours",
                        "secondary_net_value_usd",
                        "spoilage_arbitrage_usd",
                        "recommendation",
                    ]
                    avail = [c for c in display_cols if c in arb_f.columns]
                    st.dataframe(arb_f[avail], use_container_width=True, height=275, hide_index=True)
