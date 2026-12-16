"""Olist real-time e-commerce analytics dashboard (Streamlit + Plotly).

DASH_SOURCE=snapshot (default): reads dashboard/data/ (exported by lab4/export_for_dashboard.py).
DASH_SOURCE=live: reads the Delta tables in data/lake/ while lab4/pipeline.py runs,
refreshing every REFRESH seconds.
"""
import os, json
from pathlib import Path
import pandas as pd
import plotly.express as px
import streamlit as st

HERE = Path(__file__).resolve().parent
SNAP = HERE / "data"
ROOT = HERE.parent
LIVE = os.getenv("DASH_SOURCE", "snapshot") == "live"
REFRESH = int(os.getenv("REFRESH", 5))

STATES = {"AC": (-9.97, -67.81), "AL": (-9.67, -35.74), "AP": (0.03, -51.07), "AM": (-3.12, -60.02),
          "BA": (-12.97, -38.50), "CE": (-3.73, -38.52), "DF": (-15.79, -47.88), "ES": (-20.32, -40.34),
          "GO": (-16.69, -49.26), "MA": (-2.53, -44.30), "MT": (-15.60, -56.10), "MS": (-20.47, -54.62),
          "MG": (-19.92, -43.94), "PA": (-1.46, -48.50), "PB": (-7.12, -34.86), "PR": (-25.43, -49.27),
          "PE": (-8.05, -34.88), "PI": (-5.09, -42.80), "RJ": (-22.91, -43.17), "RN": (-5.79, -35.21),
          "RS": (-30.03, -51.23), "RO": (-8.76, -63.90), "RR": (2.82, -60.67), "SC": (-27.60, -48.55),
          "SP": (-23.55, -46.63), "SE": (-10.91, -37.07), "TO": (-10.18, -48.33)}

st.set_page_config(page_title="Olist Real-Time Analytics", page_icon="📦", layout="wide")


def jload(name):
    p = SNAP / name
    return pd.DataFrame(json.loads(p.read_text())) if p.exists() else pd.DataFrame()


def jdict(name):
    p = SNAP / name
    return json.loads(p.read_text()) if p.exists() else {}


def live_tables():
    if LIVE:
        from deltalake import DeltaTable
        rd = lambda t, cols=None: DeltaTable(str(ROOT / "data" / "lake" / t)).to_pyarrow_dataset().to_table(columns=cols).to_pandas()
        s = rd("silver_orders", ["order_id", "customer_state", "order_status", "payment_value", "payment_type", "n_items", "event_time"])
        tot = {"orders": len(s), "revenue": float(s.payment_value.sum()), "last_event": str(s.event_time.max())}
        return rd("gold_category"), rd("gold_state"), rd("gold_timeline"), s.sort_values("event_time").tail(500), tot
    rd = lambda n: pd.read_parquet(SNAP / f"{n}.parquet")
    return rd("gold_category"), rd("gold_state"), rd("gold_timeline"), rd("latest_orders"), jdict("live_totals.json")


st.title("📦 Olist real-time e-commerce analytics")
st.caption("Kafka → Spark Structured Streaming → Delta Lake (bronze/silver/gold) · SparkSQL · MongoDB · Spark MLlib  |  "
           + ("**LIVE** from Delta tables" if LIVE else "snapshot of a full pipeline run over 99k Olist orders"))

tab_live, tab_sales, tab_cust, tab_rev, tab_ops = st.tabs(
    ["Live orders", "Sales & trends", "Customer segments", "Reviews (MongoDB)", "Optimisation & recovery"])

with tab_live:
    @st.fragment(run_every=REFRESH if LIVE else None)
    def live_panel():
        cat, state, timeline, latest, tot = live_tables()
        orders, revenue = tot.get("orders", 0), tot.get("revenue", 0.0)
        c = st.columns(4)
        c[0].metric("Orders streamed", f"{orders:,}")
        c[1].metric("Revenue", f"R$ {revenue:,.0f}")
        c[2].metric("Avg order value", f"R$ {revenue / max(orders, 1):,.2f}")
        c[3].metric("Last event (UTC)", str(tot.get("last_event", ""))[:19])

        tl = timeline.sort_values("window_start")
        st.plotly_chart(px.bar(tl, x="window_start", y="orders", hover_data=["revenue"],
                               labels={"window_start": "event time (UTC)"},
                               title="Orders per 10-second event-time window (gold_timeline)"), width="stretch")
        l, r = st.columns(2)
        top = cat.sort_values("revenue", ascending=False).head(12)
        l.plotly_chart(px.bar(top, x="revenue", y="category", orientation="h", title="Top categories by revenue (gold_category)")
                       .update_yaxes(autorange="reversed"), width="stretch")
        g = state.copy()
        g["lat"] = g.customer_state.map(lambda s: STATES.get(s, (None, None))[0])
        g["lon"] = g.customer_state.map(lambda s: STATES.get(s, (None, None))[1])
        fig = px.scatter_geo(g.dropna(), lat="lat", lon="lon", size="revenue", hover_name="customer_state",
                             hover_data={"orders": True, "revenue": ":,.0f", "lat": False, "lon": False},
                             title="Revenue by customer state (gold_state)", size_max=45)
        fig.update_geos(scope="south america", fitbounds="locations", showcountries=True)
        r.plotly_chart(fig, width="stretch")
        st.subheader("Latest orders (silver_orders)")
        st.dataframe(latest.sort_values("event_time", ascending=False).head(15), width="stretch", hide_index=True)
    live_panel()

with tab_sales:
    gmv = jload("sql/monthly_gmv.json")
    if not gmv.empty:
        gmv = gmv[(gmv.order_month >= "2017-01") & (gmv.order_month <= "2018-08")]
        st.plotly_chart(px.line(gmv, x="order_month", y="gmv", markers=True, title="Monthly GMV (SparkSQL)"), width="stretch")
    l, r = st.columns(2)
    rbs = jload("sql/revenue_by_state.json")
    if not rbs.empty:
        l.plotly_chart(px.bar(rbs.head(12), x="state", y="revenue", hover_data=["orders", "avg_order_value"],
                              title="Revenue by state, delivered orders"), width="stretch")
    late = jload("sql/late_delivery_by_state.json")
    if not late.empty:
        r.plotly_chart(px.bar(late, x="state", y="late_pct", hover_data=["avg_days", "delivered"],
                              title="Late deliveries by state (%)"), width="stretch")

    st.subheader("Category trend detection (Spark, last 6 months)")
    tr = pd.read_parquet(SNAP / "category_trends.parquet")
    st.plotly_chart(px.bar(tr.sort_values("slope_pct"), x="slope_pct", y="category", color="trend", orientation="h",
                           height=820, color_discrete_map={"rising": "#2ca02c", "stable": "#9e9e9e", "falling": "#d62728"},
                           labels={"slope_pct": "trend slope (% of mean revenue per month)"}), width="stretch")
    mon = pd.read_parquet(SNAP / "category_monthly.parquet")
    pick = st.selectbox("Category", sorted(mon.category.unique()),
                        index=sorted(mon.category.unique()).index("health_beauty") if "health_beauty" in set(mon.category) else 0)
    m = mon[mon.category == pick].sort_values("order_month")
    fig = px.line(m, x="order_month", y=["revenue", "ma3"], markers=True, title=f"{pick}: monthly revenue and 3-month average")
    spikes = m[m.spike]
    if len(spikes):
        fig.add_scatter(x=spikes.order_month, y=spikes.revenue, mode="markers", marker=dict(size=14, symbol="star"), name="spike (z > 2)")
    st.plotly_chart(fig, width="stretch")

with tab_cust:
    prof = jload("cluster_profiles.json")
    st.subheader("K-means on recency, frequency and monetary value")
    st.dataframe(prof, width="stretch", hide_index=True)
    l, r = st.columns(2)
    sizes = pd.read_parquet(SNAP / "segment_sizes.parquet")
    l.plotly_chart(px.pie(sizes, names="segment", values="customers", title="Customers per segment", hole=0.4), width="stretch")
    smp = pd.read_parquet(SNAP / "segments_sample.parquet")
    r.plotly_chart(px.scatter(smp, x="recency", y="monetary", color="segment", log_y=True, opacity=0.6,
                              title="Recency vs spend (4,000-customer sample)", hover_data=["frequency", "state"]),
                   width="stretch")

with tab_rev:
    l, r = st.columns(2)
    dist = jload("mongo/score_distribution.json")
    if not dist.empty:
        l.plotly_chart(px.bar(dist, x="score", y="reviews", text="pct", title="Review score distribution ($group)"), width="stretch")
    cr = jload("mongo/comment_rate_by_score.json")
    if not cr.empty:
        r.plotly_chart(px.bar(cr, x="score", y="comment_pct", title="Share of reviews with a written comment (%)"), width="stretch")
    sc = jload("mongo/score_by_category.json")
    if not sc.empty:
        both = pd.concat([sc.head(8).assign(group="lowest"), sc.tail(8).assign(group="highest")])
        st.plotly_chart(px.bar(both, x="avg_score", y="category", color="group", orientation="h",
                               title="Average review score by category (lowest and highest 8)", hover_data=["reviews"]),
                        width="stretch")
    le = jload("mongo/late_effect_by_state.json")
    if not le.empty:
        st.plotly_chart(px.bar(le.melt(id_vars=["state", "n", "gap"], value_vars=["ontime_avg", "late_avg"]),
                               x="state", y="value", color="variable", barmode="group",
                               title="Late deliveries cost about 2 stars: on-time vs late average score by state"),
                        width="stretch")

with tab_ops:
    opt = jload("optimization_results.json")
    if not opt.empty:
        st.subheader("Spark job optimisation (2.25M-row scaled data, median of runs)")
        st.plotly_chart(px.bar(opt.melt(id_vars=["experiment", "speedup", "change"], value_vars=["baseline_s", "optimised_s"]),
                               x="experiment", y="value", color="variable", barmode="group", labels={"value": "seconds"},
                               hover_data=["change", "speedup"]), width="stretch")
        st.dataframe(opt, width="stretch", hide_index=True)
    rec = jdict("recovery_results.json")
    if rec:
        st.subheader("Recovery simulation: stream killed with SIGKILL, restarted from checkpoint")
        w, n = rec["with_checkpoint"], rec["checkpoint_lost"]
        c = st.columns(4)
        c[0].metric("Rows when killed", f"{rec['rows_at_crash']:,} / {w['expected']:,}")
        c[1].metric("Rows after restart", f"{w['rows']:,}")
        c[2].metric("Duplicates / missing", f"{w['duplicates']} / {w['missing']}")
        c[3].metric("If checkpoint is lost", f"{n['duplicates']:,} duplicates")
        tt = rec["time_travel"]
        st.subheader("Delta time travel: undoing a bad write with RESTORE")
        st.dataframe(pd.DataFrame([{"state": k, **tt[k]} for k in ["good", "corrupted", "restored"]]),
                     width="stretch", hide_index=True)
