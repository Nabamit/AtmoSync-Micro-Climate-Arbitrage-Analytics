"""Standalone entrypoint for the Power BI-styled AtmoSync Executive Dashboard."""

import streamlit as st

from bi_dashboard_view import render_atmosync_bi_dashboard

st.set_page_config(
    page_title="AtmoSync Spoilage Arbitrage | Executive BI",
    page_icon="🥑",
    layout="wide",
    initial_sidebar_state="collapsed",
)

render_atmosync_bi_dashboard()
