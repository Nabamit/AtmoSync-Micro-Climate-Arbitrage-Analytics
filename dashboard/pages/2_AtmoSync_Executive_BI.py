"""Multipage Streamlit wrapper for the Power BI-styled AtmoSync Executive Dashboard."""

import os
import sys

import streamlit as st

DASHBOARD_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if DASHBOARD_DIR not in sys.path:
    sys.path.insert(0, DASHBOARD_DIR)

from bi_dashboard_view import render_atmosync_bi_dashboard  # noqa: E402

st.set_page_config(
    page_title="AtmoSync Executive BI",
    page_icon="🥑",
    layout="wide",
    initial_sidebar_state="collapsed",
)

render_atmosync_bi_dashboard()
