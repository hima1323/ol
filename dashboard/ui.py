"""Shared look and feel for the dashboard: palette, Plotly template, CSS and formatters."""
import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st

# Design tokens. Every chart colour has at least 3:1 contrast on white (WCAG 1.4.11),
# blue/orange carry the main contrast so the pairs stay distinct for colour-blind readers.
ACCENT = "#2563EB"
WARN = "#D97706"
NEUTRAL = "#64748B"
PALETTE = [ACCENT, WARN, "#059669", "#7C3AED", "#DC2626", "#0891B2", "#475569", "#DB2777"]
TREND = {"rising": ACCENT, "stable": NEUTRAL, "falling": WARN}
# Chart heights: one small/medium/large scale so tiles side by side line up.
H_SM, H_MD, H_LG = 340, 380, 420
INK, MUTED, GRID = "#0F172A", "#64748B", "#E2E8F0"


def register_template():
    t = go.layout.Template()
    t.layout = go.Layout(
        font=dict(family="Inter, Segoe UI, Helvetica, Arial, sans-serif", size=13, color=INK),
        title=dict(font=dict(size=15, color=INK), x=0, xanchor="left", y=0.97),
        colorway=PALETTE,
        paper_bgcolor="#FFFFFF", plot_bgcolor="#FFFFFF",  # white tiles stay readable if a viewer picks dark mode
        margin=dict(l=10, r=10, t=48, b=10),
        xaxis=dict(gridcolor=GRID, zeroline=False, linecolor=GRID, title_font=dict(color=MUTED, size=12),
                   hoverformat=",.2~f", tickfont=dict(color="#334155")),
        yaxis=dict(gridcolor=GRID, zeroline=False, linecolor=GRID, title_font=dict(color=MUTED, size=12),
                   hoverformat=",.2~f", tickfont=dict(color="#334155")),
        legend=dict(orientation="h", yanchor="bottom", y=1.0, xanchor="left", x=0, title_text=""),
        hoverlabel=dict(bgcolor="white", bordercolor=GRID, font=dict(color=INK)),
        bargap=0.25,
    )
    pio.templates["olist"] = t
    pio.templates.default = "plotly_white+olist"


CSS = """
<style>
.block-container {padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1400px;}
h1, h2, h3 {letter-spacing: -0.01em;}
[data-testid="stVerticalBlockBorderWrapper"] {border-radius: 12px; background: #FFFFFF;}
*:focus-visible {outline: 2px solid #2563EB !important; outline-offset: 2px;}
[data-testid="stMetric"] {
  background: #FFFFFF; border: 1px solid #E2E8F0; border-radius: 12px;
  padding: 14px 16px; box-shadow: 0 1px 2px rgba(15,23,42,0.04);
}
[data-testid="stMetricLabel"] p {color: #475569; font-size: 0.85rem; font-weight: 500;}
[data-testid="stMetricValue"] {font-size: 1.65rem; font-weight: 650; color: #0F172A;}
.hero {border-radius: 16px; padding: 22px 26px; margin-bottom: 18px;
  background: linear-gradient(135deg, #EFF6FF 0%, #F8FAFC 100%); border: 1px solid #DBEAFE;}
.hero h1 {font-size: clamp(1.4rem, 2.6vw, 1.9rem); margin: 0 0 4px 0; color: #0F172A;}
.hero p {color: #334155; margin: 0; font-size: 1rem;}
.hero .meta {color: #475569; font-size: 0.85rem; margin-top: 6px;}
.pill {display: inline-block; padding: 2px 10px; margin: 8px 6px 0 0; border-radius: 999px;
  background: #FFFFFF; border: 1px solid #CBD5E1; color: #1E293B; font-size: 0.8rem; font-weight: 500;}
.insight {border-left: 4px solid #2563EB; background: #F8FAFC; padding: 10px 14px; border-radius: 6px;
  margin: 4px 0 14px 0; color: #1E293B; font-size: 0.95rem;}
.section-note {color: #475569; font-size: 0.92rem; margin: -6px 0 10px 0;}
.stTabs [data-baseweb="tab-list"] {gap: 4px;}
.stTabs [data-baseweb="tab"] {padding: 8px 14px; border-radius: 8px 8px 0 0; font-weight: 500;}
.seg {background:#FFFFFF; border:1px solid #E2E8F0; border-radius:12px; padding:14px 16px; height:100%;
  box-shadow:0 1px 2px rgba(15,23,42,0.04);}
.seg .name {font-weight:600; color:#0F172A; font-size:0.95rem;}
.seg .big {font-size:1.5rem; font-weight:650; color:#1D4ED8; margin:2px 0;}
.seg .sub {color:#475569; font-size:0.82rem;}
.seg .act {color:#1E293B; font-size:0.85rem; margin-top:8px; border-top:1px dashed #CBD5E1; padding-top:8px;}
/* Let KPI and card rows wrap on narrow windows instead of cutting labels to "Orde..." */
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] [data-testid="stMetric"]),
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] .seg) {flex-wrap: wrap; row-gap: 12px;}
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] [data-testid="stMetric"]) > [data-testid="stColumn"] {
  flex: 1 1 150px !important; min-width: 150px !important; width: auto !important;}
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] .seg) > [data-testid="stColumn"] {
  flex: 1 1 220px !important; min-width: 220px !important; width: auto !important;}
/* Side-by-side charts stack when there is not room for both */
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] .stPlotlyChart) {flex-wrap: wrap; row-gap: 12px;}
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] .stPlotlyChart) > [data-testid="stColumn"] {
  flex: 1 1 380px !important; min-width: min(380px, 100%) !important; width: auto !important;}
[data-testid="stMetricValue"] > div {overflow: visible; text-overflow: clip;}
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] [data-testid="stMetric"]) > [data-testid="stColumn"] > div,
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] [data-testid="stMetric"]) [data-testid="stVerticalBlock"],
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] [data-testid="stMetric"]) [data-testid="stElementContainer"],
[data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] [data-testid="stMetric"]) [data-testid="stMetric"] {height: 100%;}
.chart-title {font-weight: 600; font-size: 0.98rem; color: #0F172A; line-height: 1.35;}
.chart-sub {color: #475569; font-size: 0.82rem; margin-top: 1px;}
footer {visibility: hidden;}
@media (max-width: 640px) {
  .block-container {padding-left: 0.8rem; padding-right: 0.8rem; padding-top: 1rem;}
  .hero {padding: 16px 16px;} .hero h1 {font-size: 1.4rem;} .hero p {font-size: 0.92rem;}
  [data-testid="stMetricValue"] {font-size: 1.35rem;}
}
</style>
"""


def apply():
    register_template()
    st.markdown(CSS, unsafe_allow_html=True)


def hero(title, subtitle, pills, meta=""):
    chips = "".join(f'<span class="pill">{p}</span>' for p in pills)
    meta_html = f'<div class="meta">{meta}</div>' if meta else ""
    st.markdown(f'<div class="hero"><h1>{title}</h1><p>{subtitle}</p>{meta_html}{chips}</div>',
                unsafe_allow_html=True)


def insight(text):
    st.markdown(f'<div class="insight">{text}</div>', unsafe_allow_html=True)


def note(text):
    st.markdown(f'<div class="section-note">{text}</div>', unsafe_allow_html=True)


def pretty(cat):
    """health_beauty -> Health & beauty"""
    if not isinstance(cat, str):
        return cat
    s = cat.replace("_and_", " & ").replace("_", " ").strip()
    return s[:1].upper() + s[1:]


def brl(x, digits=0):
    if x >= 1e6:
        return f"R$ {x / 1e6:,.2f}M"
    if x >= 1e4 and digits == 0:
        return f"R$ {x / 1e3:,.1f}k"
    return f"R$ {x:,.{digits}f}"


def segment_card(name, big, share, stats, action, accent=None):
    style = f' style="border-top: 4px solid {accent}"' if accent else ""
    st.markdown(f'<div class="seg"{style}><div class="name">{name}</div><div class="big">{big}</div>'
                f'<div class="sub">{share}</div><div class="sub">{stats}</div>'
                f'<div class="act">{action}</div></div>', unsafe_allow_html=True)
