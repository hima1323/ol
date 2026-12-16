"""Olist real-time e-commerce analytics dashboard (Streamlit + Plotly).

DASH_SOURCE=snapshot (default): reads dashboard/data/ (exported by lab4/export_for_dashboard.py).
DASH_SOURCE=live: reads the Delta tables in data/lake/ while lab4/pipeline.py runs,
refreshing every REFRESH seconds.
"""
import os, json, sys
from pathlib import Path
import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import importlib  # noqa: E402
import ui  # noqa: E402

# Reload ui.py on every run, so a new deploy never pairs a fresh app.py with an old ui module.
ui = importlib.reload(ui)

SNAP = HERE / "data"
ROOT = HERE.parent
LIVE = os.getenv("DASH_SOURCE", "snapshot") == "live"
REFRESH = int(os.getenv("REFRESH", 5))
REPO = "https://github.com/hima1323/ol"

STATES = {"AC": (-9.97, -67.81), "AL": (-9.67, -35.74), "AP": (0.03, -51.07), "AM": (-3.12, -60.02),
          "BA": (-12.97, -38.50), "CE": (-3.73, -38.52), "DF": (-15.79, -47.88), "ES": (-20.32, -40.34),
          "GO": (-16.69, -49.26), "MA": (-2.53, -44.30), "MT": (-15.60, -56.10), "MS": (-20.47, -54.62),
          "MG": (-19.92, -43.94), "PA": (-1.46, -48.50), "PB": (-7.12, -34.86), "PR": (-25.43, -49.27),
          "PE": (-8.05, -34.88), "PI": (-5.09, -42.80), "RJ": (-22.91, -43.17), "RN": (-5.79, -35.21),
          "RS": (-30.03, -51.23), "RO": (-8.76, -63.90), "RR": (2.82, -60.67), "SC": (-27.60, -48.55),
          "SP": (-23.55, -46.63), "SE": (-10.91, -37.07), "TO": (-10.18, -48.33)}
STATE_NAMES = {"AC": "Acre", "AL": "Alagoas", "AP": "Amapá", "AM": "Amazonas", "BA": "Bahia", "CE": "Ceará",
               "DF": "Distrito Federal", "ES": "Espírito Santo", "GO": "Goiás", "MA": "Maranhão",
               "MT": "Mato Grosso", "MS": "Mato Grosso do Sul", "MG": "Minas Gerais", "PA": "Pará",
               "PB": "Paraíba", "PR": "Paraná", "PE": "Pernambuco", "PI": "Piauí", "RJ": "Rio de Janeiro",
               "RN": "Rio Grande do Norte", "RS": "Rio Grande do Sul", "RO": "Rondônia", "RR": "Roraima",
               "SC": "Santa Catarina", "SP": "São Paulo", "SE": "Sergipe", "TO": "Tocantins"}

st.set_page_config(page_title="Olist Real-Time Analytics", page_icon="📦", layout="wide",
                   menu_items={"About": "Olist big data labs 1-5: Kafka, Spark, Delta Lake, MongoDB, Streamlit."})
ui.apply()
st.logo(str(HERE / "assets" / "logo.svg"), icon_image=str(HERE / "assets" / "icon.svg"), size="large")


# ---------- data ----------
@st.cache_data
def jload(name):
    p = SNAP / name
    return pd.DataFrame(json.loads(p.read_text())) if p.exists() else pd.DataFrame()


@st.cache_data
def jdict(name):
    p = SNAP / name
    return json.loads(p.read_text()) if p.exists() else {}


@st.cache_data
def pq(name):
    return pd.read_parquet(SNAP / f"{name}.parquet")


@st.cache_data
def brazil_geo():
    # Brazil state outlines, simplified from Code for America's click_that_hood (MIT licence).
    return json.loads((SNAP / "brazil_states.geojson").read_text())


def live_tables():
    if LIVE:
        from deltalake import DeltaTable
        rd = lambda t, cols=None: DeltaTable(str(ROOT / "data" / "lake" / t)).to_pyarrow_dataset().to_table(columns=cols).to_pandas()
        s = rd("silver_orders", ["order_id", "customer_state", "order_status", "payment_value", "payment_type", "n_items", "event_time"])
        tot = {"orders": len(s), "revenue": float(s.payment_value.sum()), "last_event": str(s.event_time.max())}
        return rd("gold_category"), rd("gold_state"), rd("gold_timeline"), s.sort_values("event_time").tail(500), tot
    return pq("gold_category"), pq("gold_state"), pq("gold_timeline"), pq("latest_orders"), jdict("live_totals.json")


EMPTY = "No data for the selected states. Clear the state filter in the sidebar to see every state."


def chart(fig, height=None):
    """Every chart sits in its own bordered card, like a tile on a BI dashboard.

    The title is drawn as HTML above the chart instead of inside Plotly, so it wraps on
    narrow screens and never collides with the legend or the toolbar.
    """
    title = fig.layout.title.text or ""
    main, _, sub = title.partition("<br>")
    sub = sub.replace("<sup>", "").replace("</sup>", "")
    fig.update_layout(title_text="", legend_title_text="", modebar_orientation="v",
                      margin_t=36 if fig.layout.showlegend is not False else 26, margin_r=28)
    if height:
        fig.update_layout(height=height - 30)
    # Keep bar labels horizontal; rotated numbers are hard to read.
    fig.update_traces(textangle=0, cliponaxis=False, selector=dict(type="bar"))
    fig.update_yaxes(automargin=True)
    fig.update_xaxes(automargin=True)
    with st.container(border=True):
        if main:
            st.markdown(f'<div class="chart-title">{main}</div>'
                        + (f'<div class="chart-sub">{sub}</div>' if sub else ""), unsafe_allow_html=True)
        st.plotly_chart(fig, width="stretch", config={
            "displaylogo": False,
            "modeBarButtonsToRemove": ["select2d", "lasso2d", "autoScale2d", "zoomIn2d", "zoomOut2d"]})


# ---------- headline numbers ----------
totals = jdict("live_totals.json")
dist = jload("mongo/score_distribution.json")
rvl = jload("sql/review_vs_late.json")
N_ORDERS = totals.get("orders", 0)
GMV = totals.get("revenue", 0.0)
AVG_SCORE = float((dist.score * dist.reviews).sum() / dist.reviews.sum()) if not dist.empty else None
LATE_PCT = float(rvl.loc[rvl.delivery == "late", "reviews"].sum() / rvl.reviews.sum() * 100) if not rvl.empty else None

# ---------- sidebar ----------
with st.sidebar:
    st.caption("Big data labs 1-5 on the Olist Brazilian e-commerce dataset (99k orders, 2016-2018).")
    st.markdown("**Filters**")
    all_states = sorted(STATES)
    sel_states = st.multiselect("Customer states", all_states, placeholder="All states", key="states",
                                format_func=lambda s: f"{s} · {STATE_NAMES[s]}",
                                help="Filters the state charts, the customer sample and the latest-orders table.")
    states = sel_states or all_states
    top_n = st.slider("How many bars in top-N charts", 5, 20, 10)
    st.divider()
    st.markdown("**Data source**")
    if LIVE:
        st.success(f"Live: Delta tables, refreshed every {REFRESH}s")
    else:
        st.info("Snapshot of a full pipeline run. Set `DASH_SOURCE=live` locally to read Delta tables as they stream.")
    with st.expander("How to read this dashboard"):
        st.markdown("- **Overview** sums up the run and the main findings.\n"
                    "- Each later tab maps to one or more labs; the grey line under each heading says how the numbers were made.\n"
                    "- Hover any chart for exact values; drag to zoom, double-click to reset.\n"
                    "- Filters here apply to the state charts, the customer sample and the order tables.")
    st.markdown(f"[Source code on GitHub]({REPO})")

def replay_meta(t):
    """One line on what this run covered, e.g. '99,441 orders from Sep 2016 to Sep 2018, replayed in 4 min 42 s'."""
    try:
        secs = (pd.Timestamp(t["last_event"]) - pd.Timestamp(t["first_event"])).total_seconds()
        rate = t["orders"] / secs
        return (f"{t['orders']:,} orders placed Sep 2016 to Sep 2018 · replayed through Kafka in "
                f"{int(secs // 60)} min {int(secs % 60)} s (about {rate:,.0f} orders/s)")
    except Exception:
        return ""


# ---------- header ----------
ui.hero("Olist real-time e-commerce analytics",
        "Orders stream through Kafka into Spark and land in Delta Lake; SparkSQL, MongoDB and MLlib answer "
        "the business questions below.",
        ["Kafka", "Spark Structured Streaming", "Delta Lake", "SparkSQL", "MongoDB", "Spark MLlib", "Streamlit + Plotly"],
        meta=replay_meta(totals))
if sel_states:
    fc = st.columns([6, 1], vertical_alignment="center")
    fc[0].markdown(f":material/filter_alt: Filtered to {len(sel_states)} state{'s' if len(sel_states) > 1 else ''}: "
                   + ", ".join(sel_states))
    fc[1].button("Clear filter", on_click=lambda: st.session_state.update(states=[]), width="stretch")

tab_over, tab_live, tab_sales, tab_cust, tab_rev, tab_ops = st.tabs(
    [":material/dashboard: Overview", ":material/stream: Live stream", ":material/trending_up: Sales",
     ":material/group: Customers", ":material/reviews: Reviews", ":material/speed: Performance"])

# ---------- overview ----------
with tab_over:
    gm = jload("sql/monthly_gmv.json")
    gm = gm[(gm.order_month >= "2017-01") & (gm.order_month <= "2018-08")] if not gm.empty else gm
    mrv = jload("mongo/monthly_reviews.json")
    mrv = mrv[mrv.month >= "2017-01"] if not mrv.empty else mrv
    spark = lambda df, col: df[col].tolist() if not df.empty else None
    c = st.columns(5)
    c[0].metric("Orders", f"{N_ORDERS:,}", chart_data=spark(gm, "orders"), chart_type="area",
                help="All orders replayed through Kafka. Sparkline: delivered orders per month, Jan 2017 to Aug 2018.")
    c[1].metric("Revenue (GMV)", ui.brl(GMV), chart_data=spark(gm, "gmv"), chart_type="area",
                help="Total payment value. Sparkline: monthly GMV.")
    aov = (gm.gmv / gm.orders.where(gm.orders > 0)).round(2).tolist() if not gm.empty else None
    c[2].metric("Order value", ui.brl(GMV / max(N_ORDERS, 1), 2), chart_data=aov, chart_type="area",
                help="Revenue divided by orders. Sparkline: monthly average order value.")
    c[3].metric("Review score", f"{AVG_SCORE:.2f} / 5" if AVG_SCORE else "–", chart_data=spark(mrv, "avg_score"),
                help="Mean review score from MongoDB. Sparkline: monthly average.")
    c[4].metric("Late deliveries", f"{LATE_PCT:.1f}%" if LATE_PCT else "–",
                help="Share of reviewed orders delivered after the estimated date.")

    left, right = st.columns([3, 2], gap="large")
    with left:
        st.markdown("#### How the pipeline fits together")
        st.graphviz_chart("""
digraph {
  rankdir=LR; bgcolor="transparent";
  node [shape=box, style="rounded,filled", fillcolor="#EFF6FF", color="#93C5FD", fontname="Helvetica", fontsize=11];
  edge [color="#64748B", arrowsize=0.7];
  csv [label="Olist CSVs", fillcolor="#F1F5F9", color="#CBD5E1"];
  etl [label="Spark ETL\\n(clean → Parquet)"];
  kafka [label="Kafka topic\\nolist_orders", fillcolor="#FEF3C7", color="#FCD34D"];
  bronze [label="Delta bronze"]; silver [label="Delta silver"]; gold [label="Delta gold"];
  mongo [label="MongoDB\\nreviews", fillcolor="#DCFCE7", color="#86EFAC"];
  ml [label="Spark MLlib\\ntrends + K-means", fillcolor="#EDE9FE", color="#C4B5FD"];
  dash [label="Streamlit\\ndashboard", fillcolor="#2563EB", fontcolor="white", color="#2563EB"];
  csv -> etl -> ml; csv -> kafka -> bronze -> silver -> gold -> dash;
  csv -> mongo -> dash; etl -> dash; ml -> dash;
}""", width="stretch")
    with right:
        st.markdown("#### Where each lab lives")
        st.dataframe(pd.DataFrame([
            ("1", "Delta tables, Kafka, streaming", "Live stream"),
            ("2", "SparkSQL, CSV → Parquet ETL", "Sales"),
            ("3", "MongoDB, trends, clustering", "Customers, Reviews"),
            ("4", "Kafka → Spark → Delta + dashboard", "Live stream"),
            ("5", "Optimisation, recovery", "Performance"),
        ], columns=["Lab", "Focus", "Tab"]), hide_index=True, width="stretch")

    st.markdown("#### Key findings")
    k = st.columns(3)
    with k[0]:
        ui.insight("<b>São Paulo drives over a third of sales.</b> SP placed 42% of delivered orders and 38% of "
                   "revenue, more than the next four states combined.")
    with k[1]:
        ui.insight("<b>Late delivery costs about 1.7 stars.</b> On-time orders average 4.28 stars and late ones "
                   "2.55, and the gap holds in every large state.")
    with k[2]:
        ui.insight("<b>Two in three customers buy only once.</b> K-means puts 67% of customers in one-time "
                   "groups; only 228 are loyal (3+ orders).")

    st.markdown("#### What the data suggests doing next")
    n = st.columns(3)
    n[0].markdown(":material/local_shipping: **Fix delivery where it is slowest.** Alagoas, Maranhão, Ceará and Sergipe "
                  "wait 21+ days on average and 15-24% of orders arrive late; faster shipping there protects "
                  "review scores.")
    n[1].markdown(":material/redeem: **Win the second order.** A follow-up offer to the 35,830 recent one-timers "
                  "targets the biggest group that still remembers the shop.")
    n[2].markdown(":material/notifications_active: **Alert on late orders early.** The stream already sees each "
                  "order; flagging ones near their estimated date lets support step in before a 1-star review.")

# ---------- live ----------
with tab_live:
    ui.note("Gold tables written by the Kafka → Spark → Delta stream (lab 4). Times are event times in UTC.")
    if not LIVE:
        replay = st.toggle("Replay the stream", help="Plays back the recorded run one 10-second window per second, "
                                                     "so you can watch the totals and the timeline build up.")
        if not replay:
            st.session_state.pop("replay_i", None)
    else:
        replay = False

    @st.fragment(run_every=REFRESH if LIVE else (1 if replay else None))
    def live_panel():
        cat, state, timeline, latest, tot = live_tables()
        orders, revenue = tot.get("orders", 0), tot.get("revenue", 0.0)
        if replay:
            tl_all = timeline.sort_values("window_start").reset_index(drop=True)
            i = st.session_state.get("replay_i", 0) + 1
            if i > len(tl_all):
                i = 1
            st.session_state.replay_i = i
            timeline = tl_all.iloc[:i]
            orders, revenue = int(timeline.orders.sum()), float(timeline.revenue.sum())
            end = timeline.window_start.max() + pd.Timedelta(seconds=10)
            latest = latest[pd.to_datetime(latest.event_time, utc=True) <= end]
            tot = {**tot, "last_event": str(end)}
            st.progress(i / len(tl_all), text=f"Replaying window {i} of {len(tl_all)}")
        c = st.columns(4)
        c[0].metric("Orders so far", f"{orders:,}")
        c[1].metric("Revenue", ui.brl(revenue))
        c[2].metric("Order value", ui.brl(revenue / max(orders, 1), 2), help="Average value per order.")
        c[3].metric("Last event", str(tot.get("last_event", ""))[11:19] or "–", help="Event time of the newest order, in UTC.")

        tl = timeline.sort_values("window_start")
        if len(tl) > 4 and not LIVE and not replay:
            tl = tl.iloc[1:-1]  # drop the partial first and last windows of the replay
        fig = px.area(tl, x="window_start", y="revenue", hover_data={"orders": ":,"},
                      labels={"window_start": "Event time (UTC)", "revenue": "Revenue (R$)"},
                      title="Revenue per 10-second event-time window")
        fig.update_traces(line_color=ui.ACCENT, fillcolor="rgba(37,99,235,0.15)")
        chart(fig, ui.H_SM)
        l, r = st.columns(2, gap="large")
        top = cat.sort_values("revenue", ascending=False).head(top_n).assign(category=lambda d: d.category.map(ui.pretty))
        fig = px.bar(top, x="revenue", y="category", orientation="h", title=f"Top {top_n} categories by revenue",
                     labels={"revenue": "Revenue (R$)", "category": ""}, text_auto=".3s")
        fig.update_yaxes(autorange="reversed")
        with l:
            chart(fig, ui.H_LG)
        g = state[state.customer_state.isin(states)].copy()
        g["name"] = g.customer_state.map(STATE_NAMES)
        with r:
            measure = st.radio("Colour states by", ["Revenue", "Orders", "Average order value"], horizontal=True,
                               key="map_measure", label_visibility="collapsed")
        col = {"Revenue": "revenue", "Orders": "orders", "Average order value": "avg_order_value"}[measure]
        log = col != "avg_order_value"
        g["c"] = np.log10(g[col].clip(lower=1)) if log else g[col]
        fig = px.choropleth(g, geojson=brazil_geo(), locations="customer_state", color="c", hover_name="name",
                            hover_data={"orders": ":,", "revenue": ":,.0f", "avg_order_value": ":,.2f",
                                        "c": False, "customer_state": False},
                            color_continuous_scale="Blues", title=f"{measure} by customer state",
                            labels={"orders": "Orders", "revenue": "Revenue (R$)", "avg_order_value": "Avg order (R$)"})
        if log and len(g):
            lo, hi = int(np.floor(g.c.min())), int(np.ceil(g.c.max()))
            ticks = list(range(lo, hi + 1))
            fig.update_coloraxes(colorbar=dict(tickvals=ticks, ticktext=[f"{10 ** t:,.0f}" for t in ticks],
                                               title=("R$" if col == "revenue" else "Orders") + "<br>(log scale)"))
        else:
            fig.update_coloraxes(colorbar=dict(title="R$"))
        fig.update_traces(marker_line_color="white", marker_line_width=0.8)
        fig.update_geos(fitbounds="locations", visible=False, bgcolor="rgba(0,0,0,0)")
        with r:
            chart(fig, ui.H_LG)
        st.markdown("#### Latest orders")
        lt = latest[latest.customer_state.isin(states)].sort_values("event_time", ascending=False).head(15)
        if lt.empty:
            st.info(EMPTY, icon=":material/filter_alt_off:")
        st.dataframe(lt, width="stretch", hide_index=True, column_config={
            "order_id": st.column_config.TextColumn("Order"),
            "customer_state": st.column_config.TextColumn("State"),
            "order_status": st.column_config.TextColumn("Status"),
            "payment_value": st.column_config.NumberColumn("Paid", format="R$ %.2f"),
            "payment_type": st.column_config.TextColumn("Payment"),
            "n_items": st.column_config.NumberColumn("Items"),
            "event_time": st.column_config.DatetimeColumn("Event time", format="HH:mm:ss"),
        })
        st.download_button("Download these orders (CSV)", lt.to_csv(index=False), "latest_orders.csv",
                           "text/csv", icon=":material/download:")
    live_panel()

# ---------- sales ----------
with tab_sales:
    section = st.segmented_control("Section", ["Revenue & delivery", "Categories & payments", "Trends"],
                                   default="Revenue & delivery", key="sales_section", label_visibility="collapsed")
    section = section or "Revenue & delivery"
    if section == "Revenue & delivery":
        gmv = jload("sql/monthly_gmv.json")
        if not gmv.empty:
            gmv = gmv[(gmv.order_month >= "2017-01") & (gmv.order_month <= "2018-08")]
            fig = px.line(gmv, x="order_month", y="gmv", markers=True, title="Monthly revenue (GMV), Jan 2017 to Aug 2018",
                          labels={"order_month": "", "gmv": "GMV (R$)"})
            fig.update_traces(line_color=ui.ACCENT, line_width=3)
            chart(fig, ui.H_SM)
        l, r = st.columns(2, gap="large")
        rbs = jload("sql/revenue_by_state.json")
        if not rbs.empty:
            d = rbs[rbs.state.isin(states)].head(top_n)
            with l:
                chart(px.bar(d, x="state", y="revenue", hover_data=["orders", "avg_order_value"], text_auto=".3s",
                             title=f"Revenue by state<br><sup>Top {top_n}, delivered orders</sup>",
                             labels={"state": "", "revenue": "Revenue (R$)"}), ui.H_MD)
        late = jload("sql/late_delivery_by_state.json")
        if not late.empty:
            d = late[late.state.isin(states)].sort_values("late_pct", ascending=False).head(top_n)
            fig = px.bar(d, x="state", y="late_pct", hover_data=["avg_days", "delivered"], text_auto=".1f",
                         title=f"Share of deliveries that arrived late<br><sup>Top {top_n} states, %</sup>",
                         labels={"state": "", "late_pct": "Late (%)"})
            fig.update_traces(marker_color=ui.WARN)
            with r:
                chart(fig, ui.H_MD)

            st.markdown("#### Delivery time vs. lateness")
            d2 = late[late.state.isin(states)].assign(name=lambda x: x.state.map(STATE_NAMES))
            fig = px.scatter(d2, x="avg_days", y="late_pct", size="delivered", text="state", hover_name="name",
                             size_max=48, hover_data={"delivered": ":,", "state": False},
                             labels={"avg_days": "Average days from purchase to delivery", "late_pct": "Late (%)"},
                             title="Slower states have more late orders<br><sup>Bubble size = orders</sup>")
            fig.update_traces(marker=dict(color=ui.ACCENT, opacity=0.55, line=dict(width=1, color="white")),
                              textposition="top center", textfont=dict(size=11))
            chart(fig, ui.H_LG)

    if section == "Categories & payments":
        topc = jload("sql/top_categories.json")
        if not topc.empty:
            st.markdown("#### Best-selling categories")
            topc = topc.assign(category=topc.category.map(ui.pretty),
                               share=topc.revenue / topc.revenue.max(),
                               avg_price=topc.revenue / topc.items_sold)
            st.dataframe(topc[["category", "revenue", "share", "items_sold", "avg_price"]], hide_index=True,
                         width="stretch", column_config={
                             "category": "Category",
                             "revenue": st.column_config.NumberColumn("Revenue", format="R$ %.0f"),
                             "share": st.column_config.ProgressColumn("vs. top category", min_value=0, max_value=1,
                                                                      format="percent"),
                             "items_sold": st.column_config.NumberColumn("Items sold", format="%d"),
                             "avg_price": st.column_config.NumberColumn("Avg item price", format="R$ %.2f"),
                         })

        st.markdown("#### How customers pay")
        pay = jload("sql/payment_mix.json")
        l, r = st.columns([2, 3], gap="large")
        if not pay.empty:
            pay = pay.assign(method=pay.payment_type.str.replace("_", " ").str.capitalize())
            fig = px.pie(pay, names="method", values="value", hole=0.6, title="Share of payment value")
            fig.update_traces(textinfo="percent+label", showlegend=False)
            with l:
                chart(fig, ui.H_SM)
            with r:
                st.dataframe(pay[["method", "payments", "value", "avg_installments"]], hide_index=True, width="stretch",
                             column_config={
                                 "method": "Method",
                                 "payments": st.column_config.NumberColumn("Payments", format="%d"),
                                 "value": st.column_config.NumberColumn("Value", format="R$ %.0f"),
                                 "avg_installments": st.column_config.NumberColumn("Avg instalments", format="%.1f"),
                             })
                ui.insight("<b>Cards carry the business.</b> Credit cards pay for about 78% of the value, "
                           "usually split into 3 to 4 instalments; boleto (bank slip) is the main alternative.")

        sellers = jload("sql/top_sellers_per_state.json")
        if not sellers.empty:
            st.markdown("#### Top seller in each of the 10 biggest seller states")
            ui.note("SparkSQL window function: RANK() over revenue, partitioned by seller state.")
            s = sellers.assign(seller=sellers.seller_id.str[:8] + "…").sort_values("revenue", ascending=False)
            fig = px.bar(s, x="revenue", y="state", orientation="h", text="seller", hover_data=["seller_id"],
                         labels={"revenue": "Revenue (R$)", "state": ""})
            fig.update_yaxes(autorange="reversed")
            fig.update_traces(textposition="inside", insidetextanchor="start", marker_color=ui.ACCENT)
            chart(fig, ui.H_SM)

    if section == "Trends":
        st.markdown("#### Category trend detection")
        ui.note("Spark fits a linear slope to each category's revenue over the last six months; "
                "a slope above +5% of mean monthly revenue counts as rising, below -5% as falling.")
        tr = pq("category_trends").assign(category=lambda d: d.category.map(ui.pretty))
        counts = tr.trend.value_counts()
        c = st.columns(3)
        c[0].metric("Rising categories", int(counts.get("rising", 0)))
        c[1].metric("Stable categories", int(counts.get("stable", 0)))
        c[2].metric("Falling categories", int(counts.get("falling", 0)))
        show_all = st.toggle("Show every category", help="Off: the 8 fastest-rising and 8 fastest-falling only.")
        d = tr.sort_values("slope_pct")
        if not show_all:
            d = pd.concat([d.head(8), d.tail(8)]).drop_duplicates("category")
        fig = px.bar(d, x="slope_pct", y="category", color="trend", orientation="h", text_auto=".0f",
                     color_discrete_map=ui.TREND, category_orders={"trend": ["rising", "stable", "falling"]},
                     title="Fastest-moving categories over the last six months" if not show_all else "All categories",
                     labels={"slope_pct": "Trend slope (% of mean revenue per month)", "category": "", "trend": ""})
        fig.add_vline(x=0, line_color=ui.MUTED)
        fig.update_yaxes(categoryorder="array", categoryarray=d.category.tolist())  # biggest riser on top
        fig.update_traces(textposition="outside", cliponaxis=False)
        chart(fig, 24 * len(d) + 110)
        mon = pq("category_monthly")
        cats = sorted(mon.category.unique())
        pick = st.selectbox("Look at one category", cats, format_func=ui.pretty,
                            index=cats.index("health_beauty") if "health_beauty" in cats else 0)
        m = mon[mon.category == pick].sort_values("order_month")
        fig = px.line(m, x="order_month", y=["revenue", "ma3"], markers=True,
                      title=f"{ui.pretty(pick)}: monthly revenue and 3-month average",
                      labels={"order_month": "", "value": "Revenue (R$)", "variable": ""})
        fig.for_each_trace(lambda t: t.update(name={"revenue": "Monthly revenue", "ma3": "3-month average"}[t.name]))
        spikes = m[m.spike]
        if len(spikes):
            fig.add_scatter(x=spikes.order_month, y=spikes.revenue, mode="markers",
                            marker=dict(size=14, symbol="star", color=ui.WARN), name="Spike (z > 2)")
        chart(fig, ui.H_SM)

# ---------- customers ----------
with tab_cust:
    ui.note("Spark MLlib K-means on recency, frequency and monetary value (RFM), standardised; k=5 chosen by silhouette score.")
    prof = jload("cluster_profiles.json")
    SEG_COLORS = {"Recent one-timers": "#0891B2", "Lapsed one-timers": ui.WARN, "Big spenders": ui.ACCENT,
                  "Repeat buyers": "#7C3AED", "Loyal (3+ orders)": "#059669"}  # lapsed = warning, loyal = good
    ACTIONS = {"Recent one-timers": "Send a second-order coupon while they still remember the shop.",
               "Lapsed one-timers": "Win-back campaign; many may never return.",
               "Big spenders": "High basket value: premium picks and free shipping.",
               "Repeat buyers": "Already returning: loyalty points to make it a habit.",
               "Loyal (3+ orders)": "Best customers: early access and personal thanks."}
    total_c = int(prof.customers.sum())
    cards = st.columns(len(prof))
    for col, (_, p) in zip(cards, prof.sort_values("customers", ascending=False).iterrows()):
        with col:
            ui.segment_card(p.segment, f"{p.customers:,}", f"{p.customers / total_c:.1%} of customers",
                            f"{p.frequency:.1f} orders · {ui.brl(p.monetary, 0)} spent · {p.recency:.0f} days ago",
                            ACTIONS.get(p.segment, ""), accent=SEG_COLORS.get(p.segment))
    repeat = prof.loc[prof.frequency >= 2, "customers"].sum() / total_c
    ui.insight(f"<b>Only {repeat:.1%} of customers ever came back.</b> Growth here depends on a second order: "
               "the two one-time groups are the biggest lever.")
    with st.expander("Segment profiles as a table"):
        st.dataframe(prof.drop(columns=["cluster"]), width="stretch", hide_index=True, column_config={
            "segment": st.column_config.TextColumn("Segment"),
            "customers": st.column_config.NumberColumn("Customers", format="%d"),
            "recency": st.column_config.NumberColumn("Days since last order", format="%.0f"),
            "frequency": st.column_config.NumberColumn("Orders per customer", format="%.1f"),
            "monetary": st.column_config.NumberColumn("Total spend", format="R$ %.2f"),
        })
    l, r = st.columns(2, gap="large")
    sizes = pq("segment_sizes")
    with l:
        chart(px.pie(sizes, names="segment", values="customers", title="Customers per segment", hole=0.55,
                     color="segment", color_discrete_map=SEG_COLORS), ui.H_MD)
    smp = pq("segments_sample")
    smp = smp[smp.state.isin(states)]
    with r:
        if smp.empty:
            st.info(EMPTY, icon=":material/filter_alt_off:")
        chart(px.scatter(smp, x="recency", y="monetary", color="segment", color_discrete_map=SEG_COLORS, log_y=True, opacity=0.55,
                         title="Recency vs spend (4,000-customer sample)", hover_data=["frequency", "state"],
                         labels={"recency": "Days since last order", "monetary": "Total spend (R$, log)"}), ui.H_MD)

    st.markdown("#### Segment explorer")
    seg_names = prof.sort_values("customers", ascending=False).segment.tolist()
    pick_seg = st.segmented_control("Segment", seg_names, default=seg_names[0], key="seg_pick",
                                    label_visibility="collapsed") or seg_names[0]
    ss = pq("segments_sample")
    ss = ss[(ss.segment == pick_seg) & ss.state.isin(states)]
    if ss.empty:
        st.info(EMPTY, icon=":material/filter_alt_off:")
    else:
        if len(ss) < 30:
            ui.note(f"Only {len(ss)} customers of this segment are in the 4,000-customer sample, so read these shapes loosely.")
        l, r = st.columns(2, gap="large")
        fig = px.histogram(ss[ss.monetary <= ss.monetary.quantile(0.99)], x="monetary", nbins=30, title=f"{pick_seg}: spend per customer<br><sup>Top 1% hidden</sup>",
                           labels={"monetary": "Total spend (R$)", "count": "Customers"},
                           color_discrete_sequence=[SEG_COLORS.get(pick_seg, ui.ACCENT)])
        fig.update_layout(yaxis_title="Customers", bargap=0.05)
        fig.update_xaxes(range=[0, float(ss.monetary.quantile(0.99)) * 1.05])  # hide the extreme 1% tail
        with l:
            chart(fig, ui.H_SM)
        top_st = (ss.state.value_counts(normalize=True).head(8).mul(100).rename_axis("state")
                  .reset_index(name="share"))
        fig = px.bar(top_st, x="state", y="share", text_auto=".0f", title=f"{pick_seg}: where they live<br><sup>Top 8 states, % of segment</sup>",
                     labels={"state": "", "share": "Share of segment (%)"},
                     color_discrete_sequence=[SEG_COLORS.get(pick_seg, ui.ACCENT)])
        with r:
            chart(fig, ui.H_SM)

# ---------- reviews ----------
with tab_rev:
    ui.note("Aggregation pipelines run on the MongoDB reviews collection (lab 3).")
    mr = jload("mongo/monthly_reviews.json")
    if not mr.empty:
        mr = mr[mr.month >= "2017-01"]
        from plotly.subplots import make_subplots
        fig = make_subplots(specs=[[{"secondary_y": True}]])
        fig.add_bar(x=mr.month, y=mr.reviews, name="Reviews", marker_color=ui.NEUTRAL, opacity=0.55)
        fig.add_scatter(x=mr.month, y=mr.avg_score, name="Average stars", mode="lines+markers",
                        line=dict(color=ui.ACCENT, width=3), secondary_y=True)
        fig.update_layout(title="Reviews per month and average score")
        fig.update_yaxes(title_text="Reviews", secondary_y=False)
        fig.update_yaxes(title_text="Average stars", range=[3, 5], dtick=0.5, tickformat=".1f",
                         secondary_y=True, showgrid=False)
        chart(fig, ui.H_SM)
        worst = mr.loc[mr.avg_score.idxmin()]
        ui.insight(f"<b>The weakest month was {pd.Timestamp(worst.month).strftime('%B %Y')}</b> at "
                   f"{worst.avg_score:.2f} stars, while review volume stayed near its peak.")
    l, r = st.columns(2, gap="large")
    if not dist.empty:
        with l:
            dd = dist.assign(tone=dist.score.map(lambda v: "1-2 stars" if v <= 2 else ("3 stars" if v == 3 else "4-5 stars")))
            fig = px.bar(dd, x="score", y="reviews", text="pct", color="tone", title="Review score distribution",
                         color_discrete_map={"1-2 stars": ui.WARN, "3 stars": ui.NEUTRAL, "4-5 stars": ui.ACCENT},
                         labels={"score": "Stars", "reviews": "Reviews", "tone": ""})
            fig.update_traces(texttemplate="%{text:.1f}%", textposition="outside")
            fig.update_layout(showlegend=False)
            chart(fig, ui.H_SM)
    cr = jload("mongo/comment_rate_by_score.json")
    if not cr.empty:
        fig = px.bar(cr, x="score", y="comment_pct", text="comment_pct", title="Reviews with a written comment",
                     labels={"score": "Stars", "comment_pct": "With comment (%)"})
        fig.update_traces(texttemplate="%{text:.0f}%", textposition="outside", marker_color=ui.NEUTRAL)
        with r:
            chart(fig, ui.H_SM)
        lo, hi = cr.loc[cr.score == 1, "comment_pct"], cr.loc[cr.score == 5, "comment_pct"]
        if len(lo) and len(hi):
            ui.insight(f"<b>Unhappy customers explain themselves.</b> {lo.iloc[0]:.0f}% of 1-star reviews carry a "
                       f"comment, against {hi.iloc[0]:.0f}% of 5-star ones, so the text is where the complaints are.")
    sc = jload("mongo/score_by_category.json")
    if not sc.empty:
        both = pd.concat([sc.head(8).assign(group="Lowest rated"), sc.tail(8).assign(group="Highest rated")])
        both["category"] = both.category.map(ui.pretty)
        chart(px.bar(both, x="avg_score", y="category", color="group", orientation="h",
                     title="Average review score by category<br><sup>Lowest and highest 8</sup>", hover_data=["reviews"],
                     labels={"avg_score": "Average stars", "category": "", "group": ""},
                     color_discrete_map={"Lowest rated": ui.WARN, "Highest rated": ui.ACCENT},
                     text_auto=".2f", range_x=[3, 4.7]), ui.H_LG + 60)
    le = jload("mongo/late_effect_by_state.json")
    if not le.empty:
        shown = le[le.state.isin(states)]
    if not le.empty and shown.empty:
        st.info("The on-time vs late comparison covers the 17 states with enough late orders. "
                "None of the selected states is among them.", icon=":material/info:")
    elif not le.empty:
        g_lo, g_hi = shown.gap.min(), shown.gap.max()
        gap_title = (f"Late deliveries cost {g_lo:.1f} to {g_hi:.1f} stars in each state shown"
                     if len(shown) > 1 else f"Late deliveries cost {g_hi:.1f} stars here")
        d = shown.melt(id_vars=["state", "n", "gap"], value_vars=["ontime_avg", "late_avg"])
        d["variable"] = d.variable.map({"ontime_avg": "On time", "late_avg": "Late"})
        chart(px.bar(d, x="state", y="value", color="variable", barmode="group",
                     title=gap_title,
                     labels={"state": "", "value": "Average stars", "variable": ""}), ui.H_MD)

# ---------- performance & recovery ----------
with tab_ops:
    opt = jload("optimization_results.json")
    if not opt.empty:
        st.markdown("#### Spark job optimisation")
        ui.note("Each experiment ran on 2.25M rows (Olist scaled ×20); times are the median of several runs.")
        full = opt[opt.experiment == "full pipeline"]
        if len(full):
            f = full.iloc[0]
            c = st.columns(3)
            c[0].metric("Full pipeline before", f"{f.baseline_s:.2f} s")
            c[1].metric("Full pipeline after", f"{f.optimised_s:.2f} s", f"-{(1 - f.optimised_s / f.baseline_s):.0%}",
                        delta_color="inverse")
            c[2].metric("Speed-up", f"{f.speedup:.1f}×")
        d = opt.sort_values("speedup").assign(label=lambda x: x.speedup.map(lambda v: f"{v:.1f}×"),
                                               name=lambda x: x.experiment.str.capitalize())
        fig = px.bar(d, x="speedup", y="name", orientation="h", text="label", hover_data=["change"],
                     title="How much faster each change made the job",
                     labels={"speedup": "Speed-up (baseline time ÷ optimised time)", "name": ""})
        fig.update_traces(marker_color=[ui.ACCENT if e == "full pipeline" else ui.NEUTRAL for e in d.experiment],
                          textposition="outside")
        fig.add_vline(x=1, line_dash="dot", line_color=ui.MUTED)
        fig.update_xaxes(range=[0, d.speedup.max() * 1.18])  # room for the outside labels
        chart(fig, ui.H_SM)
        WHY = {"broadcast join": "Ships the small products and sellers tables to every executor, so the big table never shuffles.",
               "shuffle partitions": "The default 200 partitions are mostly tiny tasks on one machine; 8 is two per core.",
               "cache reused data": "The expensive join runs once and later queries read it from memory.",
               "partition pruning": "Data is split by order month on disk, so a one-month query opens one folder."}
        cards = st.columns(len(WHY))
        for col, (_, o) in zip(cards, opt[opt.experiment.isin(WHY)].iterrows()):
            with col:
                ui.segment_card(o.experiment.capitalize(), f"{o.speedup:.1f}× faster",
                                f"{o.baseline_s:.2f} s → {o.optimised_s:.2f} s", o.change, WHY[o.experiment])
        with st.expander("Timings and what changed"):
            st.dataframe(opt, width="stretch", hide_index=True, column_config={
                "experiment": "Experiment", "change": "What changed",
                "baseline_s": st.column_config.NumberColumn("Baseline (s)", format="%.2f"),
                "optimised_s": st.column_config.NumberColumn("Optimised (s)", format="%.2f"),
                "speedup": st.column_config.NumberColumn("Speed-up", format="%.2f×"),
            })

    rec = jdict("recovery_results.json")
    if rec:
        st.markdown("#### Recovery simulation")
        ui.note("The streaming job was killed with SIGKILL mid-run, then restarted with its checkpoint, "
                "and once more with the checkpoint deleted.")
        w, n = rec["with_checkpoint"], rec["checkpoint_lost"]
        c = st.columns(4)
        c[0].metric("Rows when killed", f"{rec['rows_at_crash']:,}",
                    help=f"Rows in the sink when the job was killed, out of {w['expected']:,} expected.")
        c[1].metric("Rows after restart", f"{w['rows']:,}", "exactly once", delta_color="off")
        c[2].metric("Catch-up time", f"{rec.get('catch_up_seconds', 0):.0f} s")
        c[3].metric("Without checkpoint", f"{n['duplicates']:,} duplicates")
        l, r = st.columns(2, gap="large")
        steps = pd.DataFrame({"step": ["Killed mid-stream", "Restart with checkpoint", "Restart, checkpoint lost"],
                              "rows": [rec["rows_at_crash"], w["rows"], n["rows"]],
                              "kind": ["partial", "correct", "wrong"]})
        fig = px.bar(steps, x="step", y="rows", color="kind", text_auto=",",
                     color_discrete_map={"partial": ui.NEUTRAL, "correct": ui.ACCENT, "wrong": ui.WARN},
                     title="Rows in the Delta sink at each step", labels={"step": "", "rows": "Rows"})
        fig.add_hline(y=w["expected"], line_dash="dash", line_color=ui.MUTED,
                      annotation_text=f"expected {w['expected']:,}", annotation_position="top left")
        fig.update_layout(showlegend=False)
        with l:
            chart(fig, ui.H_SM)
        tt = rec["time_travel"]
        tv = pd.DataFrame([{"state": k.capitalize(), **tt[k]} for k in ["good", "corrupted", "restored"]])
        fig = px.bar(tv, x="state", y="revenue", text_auto=".3s", color="state",
                     color_discrete_map={"Good": ui.ACCENT, "Corrupted": ui.WARN, "Restored": ui.ACCENT},
                     hover_data=["rows"], title=f"Delta time travel: RESTORE to version {tt.get('good_version', '')}",
                     labels={"state": "", "revenue": "Table revenue (R$)"})
        fig.update_layout(showlegend=False)
        with r:
            chart(fig, ui.H_SM)
        ui.insight("<b>The checkpoint is what makes recovery exact.</b> With it, the restarted job wrote every order "
                   "once; without it, Kafka replayed from the start and every order landed twice. A bad overwrite "
                   "was undone in one RESTORE command.")
