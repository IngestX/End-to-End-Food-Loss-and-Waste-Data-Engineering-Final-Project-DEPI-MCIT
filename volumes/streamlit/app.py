"""
Food Loss & Food Balance: dashboard on the Gold tables in Hive (database food_loss_gold).
Pages: Overview, Loss explorer, Survey vs balance sheets, Balance explorer, Data quality + Floating AI Chatbot.
Styled with official FAO brand colors (#0072BC Primary Blue, #004C8C Deep Navy, #2E7D32 Agricultural Green).

Run (from the project folder):  docker compose --profile streamlit up -d --build streamlit
Open:                           http://localhost:8501
"""
import os
import re
import time

import altair as alt
import pandas as pd
import streamlit as st

HIVE = dict(
    host=os.getenv("HIVE_HOST", "hive"),
    port=int(os.getenv("HIVE_PORT", "10000")),
    username=os.getenv("HIVE_USER", "user"),
    database=os.getenv("HIVE_DB", "food_loss_gold"),
)

# Official FAO Brand Palette
FAO_BLUE = "#0072BC"
FAO_NAVY = "#004C8C"
FAO_GREEN = "#2E7D32"
FAO_LIGHT_BG = "#F0F6FC"

st.set_page_config(page_title="Food Loss & Food Balance | FAO Data", page_icon="🌾", layout="wide")

# ---------------------------------------------------------------- custom FAO UI & floating chatbot CSS
st.markdown(
    f"""
    <style>
    /* Page & Sidebar Surfaces */
    .stApp {{
        background-color: #F8FAFC;
    }}
    section[data-testid="stSidebar"] {{
        background-color: {FAO_LIGHT_BG};
        border-right: 1px solid #D6E6F5;
    }}
    section[data-testid="stSidebar"] h1,
    section[data-testid="stSidebar"] h2,
    section[data-testid="stSidebar"] h3 {{
        color: {FAO_NAVY};
    }}

    /* Clearance below Streamlit's top header bar & cleaner typography */
    .block-container {{
        padding-top: 3.5rem;
        padding-bottom: 5rem;
    }}
    h1 {{
        color: {FAO_NAVY} !important;
    }}
    h2, h3 {{
        color: #102A43 !important;
    }}

    /* Metric cards styling with FAO Blue top accent */
    div[data-testid="stMetric"] {{
        background-color: #ffffff;
        border: 1px solid #D9E2EC;
        border-top: 4px solid {FAO_BLUE};
        border-radius: 10px;
        padding: 14px 18px;
        box-shadow: 0 2px 6px rgba(0, 76, 140, 0.05);
    }}
    div[data-testid="stMetric"] label {{
        font-size: 0.85rem;
        color: #486581;
        font-weight: 600;
    }}
    div[data-testid="stMetricValue"] {{
        color: {FAO_NAVY};
    }}

    /* Pill-style tabs in FAO Blue */
    button[data-baseweb="tab"] {{
        border-radius: 8px 8px 0 0;
        padding: 10px 18px;
        font-weight: 600;
        color: #334E68;
    }}
    button[data-baseweb="tab"][aria-selected="true"] {{
        color: {FAO_BLUE} !important;
        border-bottom-color: {FAO_BLUE} !important;
    }}
    div[data-baseweb="tab-highlight"] {{
        background-color: {FAO_BLUE} !important;
    }}

    /* Primary & Download Buttons */
    div.stDownloadButton > button {{
        border: 1px solid {FAO_BLUE};
        color: {FAO_BLUE};
        background-color: #ffffff;
        border-radius: 8px;
        font-weight: 600;
    }}
    div.stDownloadButton > button:hover {{
        background-color: {FAO_BLUE};
        color: #ffffff;
    }}

    /* Floating bottom-right chatbot launcher button (FAO Blue Gradient) */
    div[data-testid="stPopover"] {{
        position: fixed;
        bottom: 24px;
        right: 24px;
        z-index: 9999;
        width: auto !important;
    }}
    div[data-testid="stPopover"] > button {{
        background: linear-gradient(135deg, {FAO_BLUE} 0%, {FAO_NAVY} 100%) !important;
        color: #ffffff !important;
        border: none !important;
        border-radius: 999px !important;
        padding: 12px 22px !important;
        font-size: 0.95rem !important;
        font-weight: 600 !important;
        box-shadow: 0 8px 24px rgba(0, 114, 188, 0.35) !important;
        transition: transform 0.15s ease, box-shadow 0.15s ease !important;
    }}
    div[data-testid="stPopover"] > button:hover {{
        transform: translateY(-2px);
        box-shadow: 0 12px 28px rgba(0, 76, 140, 0.45) !important;
    }}
    div[data-testid="stPopover"] > button p,
    div[data-testid="stPopover"] > button svg {{
        color: #ffffff !important;
        fill: #ffffff !important;
    }}

    /* Popover panel sizing */
    div[data-testid="stPopoverBody"] {{
        width: min(560px, 92vw) !important;
        border-radius: 16px !important;
        border: 1px solid #D6E6F5 !important;
        box-shadow: 0 20px 40px rgba(0, 76, 140, 0.18) !important;
    }}
    </style>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------- data access & aggressive caching
@st.cache_data(ttl=3600, show_spinner=False)
def q(sql: str) -> pd.DataFrame:
    """Run one SELECT on Hive and cache the result for 1 hour."""
    from pyhive import hive

    conn = hive.Connection(**HIVE)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        cols = [d[0].split(".")[-1] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


@st.cache_data(ttl=3600, show_spinner=False)
def load_in_memory_warehouse() -> dict:
    """
    Load all compact Gold tables once per hour so filter changes in Overview,
    Loss Explorer, Survey vs Balance, and Data Quality execute locally in milliseconds
    with ZERO Hive round-trips.
    """
    dim_date = q("SELECT year FROM dim_date ORDER BY year")
    dim_country = q("SELECT country_key, country_name, in_balance, is_aggregate FROM dim_country")
    dim_item = q("SELECT item_key, item_name, is_group_total FROM dim_item")

    fact_loss = q(
        """
        SELECT
            f.country_key,
            c.country_name,
            c.is_aggregate,
            f.item_key,
            f.cpc_code,
            f.commodity,
            f.year,
            f.food_supply_stage,
            f.record_count,
            f.mean_loss,
            f.min_loss,
            f.max_loss,
            f.methods
        FROM fact_food_loss f
        JOIN dim_country c ON f.country_key = c.country_key
        """
    )
    fact_loss["weighted_loss_sum"] = fact_loss["mean_loss"] * fact_loss["record_count"]
    fact_loss["is_aggregate"] = fact_loss["is_aggregate"].astype(bool)

    loss_vs_bal = q(
        """
        SELECT
            c.country_name AS country,
            i.item_name AS item,
            l.year AS year,
            ROUND(l.survey_loss_pct, 2) AS survey_pct,
            ROUND(l.fbs_loss_pct, 2) AS balance_pct,
            l.survey_records AS survey_records
        FROM loss_vs_balance l
        JOIN dim_country c ON l.country_key = c.country_key
        JOIN dim_item i ON l.item_key = i.item_key
        """
    )
    loss_vs_bal["gap"] = (loss_vs_bal["survey_pct"] - loss_vs_bal["balance_pct"]).abs().round(2)

    balance_count = int(q("SELECT COUNT(*) AS n FROM fact_food_balance")["n"].iloc[0])
    balance_elements = q("SELECT DISTINCT element_code, element, unit FROM fact_food_balance ORDER BY element")
    rejects_summary = q("SELECT source, reason_code, COUNT(*) AS rows_removed FROM rejects GROUP BY source, reason_code")

    return {
        "years": dim_date["year"].astype(int).tolist(),
        "dim_country": dim_country,
        "dim_item": dim_item,
        "fact_loss": fact_loss,
        "loss_vs_bal": loss_vs_bal,
        "balance_count": balance_count,
        "balance_elements": balance_elements,
        "rejects_summary": rejects_summary,
        "countries": sorted(fact_loss["country_name"].dropna().unique().tolist()),
        "commodities": sorted(fact_loss["commodity"].dropna().unique().tolist()),
        "stages": sorted(fact_loss["food_supply_stage"].dropna().unique().tolist()),
    }


@st.cache_data(ttl=3600, show_spinner=False)
def compute_loss_views(
    y0: int,
    y1: int,
    min_rec: int,
    sel_c: tuple[str, ...],
    sel_k: tuple[str, ...],
    sel_s: tuple[str, ...],
) -> dict[str, pd.DataFrame]:
    """
    Cached per unique filter tuple (y0, y1, min_rec, sel_c, sel_k, sel_s).
    Re-selecting any previous filter combination returns immediately from cache.
    """
    df = load_in_memory_warehouse()["fact_loss"]
    mask = df["year"].between(y0, y1)
    if sel_c:
        mask &= df["country_name"].isin(sel_c)
    if sel_k:
        mask &= df["commodity"].isin(sel_k)
    if sel_s:
        mask &= df["food_supply_stage"].isin(sel_s)

    sub = df.loc[mask]
    if sub.empty:
        empty = pd.DataFrame()
        return {"top_comm": empty, "top_cty": empty, "by_year": empty, "by_stage": empty, "detail": empty}

    # 1. Top 15 commodities
    g_comm = (
        sub.groupby("commodity", as_index=False)
        .agg(w_sum=("weighted_loss_sum", "sum"), records=("record_count", "sum"))
    )
    g_comm = g_comm[g_comm["records"] >= min_rec].copy()
    g_comm["avg_loss_pct"] = (g_comm["w_sum"] / g_comm["records"]).round(2)
    top_comm = g_comm[["commodity", "avg_loss_pct", "records"]].sort_values("avg_loss_pct", ascending=False).head(15)

    # 2. Top 15 countries (excluding aggregates)
    non_agg = sub[~sub["is_aggregate"]]
    g_cty = (
        non_agg.groupby("country_name", as_index=False)
        .agg(w_sum=("weighted_loss_sum", "sum"), records=("record_count", "sum"))
        .rename(columns={"country_name": "country"})
    )
    g_cty = g_cty[g_cty["records"] >= min_rec].copy()
    g_cty["avg_loss_pct"] = (g_cty["w_sum"] / g_cty["records"]).round(2)
    top_cty = g_cty[["country", "avg_loss_pct", "records"]].sort_values("avg_loss_pct", ascending=False).head(15)

    # 3. Trend by year
    by_year = (
        sub.groupby("year", as_index=False)
        .agg(w_sum=("weighted_loss_sum", "sum"), records=("record_count", "sum"))
        .sort_values("year")
    )
    by_year["avg_loss_pct"] = (by_year["w_sum"] / by_year["records"]).round(2)
    by_year = by_year[["year", "avg_loss_pct", "records"]]

    # 4. By supply-chain stage
    by_stage = (
        sub.groupby("food_supply_stage", as_index=False)
        .agg(w_sum=("weighted_loss_sum", "sum"), records=("record_count", "sum"))
        .rename(columns={"food_supply_stage": "stage"})
    )
    by_stage["avg_loss_pct"] = (by_stage["w_sum"] / by_stage["records"]).round(2)
    by_stage = by_stage[["stage", "avg_loss_pct", "records"]].sort_values("avg_loss_pct", ascending=False)

    # 5. Detail table (top 200 by records)
    detail = (
        sub.groupby(["commodity", "food_supply_stage"], as_index=False)
        .agg(
            records=("record_count", "sum"),
            w_sum=("weighted_loss_sum", "sum"),
            min_pct=("min_loss", "min"),
            max_pct=("max_loss", "max"),
            methods=("methods", "max"),
        )
        .rename(columns={"food_supply_stage": "stage"})
    )
    detail["avg_loss_pct"] = (detail["w_sum"] / detail["records"]).round(2)
    detail = (
        detail[["commodity", "stage", "records", "avg_loss_pct", "min_pct", "max_pct", "methods"]]
        .sort_values("records", ascending=False)
        .head(200)
    )

    return {
        "top_comm": top_comm,
        "top_cty": top_cty,
        "by_year": by_year,
        "by_stage": by_stage,
        "detail": detail,
    }


@st.cache_data(ttl=3600, show_spinner=False)
def compute_comparison_view(y0: int, y1: int, sel_c: tuple[str, ...]) -> pd.DataFrame:
    """Cached per unique (y0, y1, sel_c) combination."""
    df = load_in_memory_warehouse()["loss_vs_bal"]
    mask = df["year"].between(y0, y1)
    if sel_c:
        mask &= df["country"].isin(sel_c)
    return df.loc[mask].head(3000).reset_index(drop=True)


@st.cache_data(ttl=3600, show_spinner=False)
def get_balance_series(country_key: int, item_key: int, element_code: int) -> pd.DataFrame:
    """Only queries Hive once per unique (country, item, element) selection."""
    return q(
        f"SELECT year, SUM(value) AS value FROM fact_food_balance "
        f"WHERE country_key = {int(country_key)} AND item_key = {int(item_key)} "
        f"AND element_code = {int(element_code)} GROUP BY year ORDER BY year"
    )


def hbar(df, cat, val, title, color=FAO_BLUE):
    chart = (
        alt.Chart(df)
        .mark_bar(color=color, cornerRadiusEnd=4)
        .encode(
            x=alt.X(f"{val}:Q", title=title),
            y=alt.Y(f"{cat}:N", sort="-x", title=None),
            tooltip=list(df.columns),
        )
    )
    st.altair_chart(chart, use_container_width=True)


def line(df, x, y, title, color=FAO_GREEN):
    chart = (
        alt.Chart(df)
        .mark_line(point=True, color=color, strokeWidth=2.5)
        .encode(
            x=alt.X(f"{x}:O", title="Year"),
            y=alt.Y(f"{y}:Q", title=title),
            tooltip=list(df.columns),
        )
    )
    st.altair_chart(chart, use_container_width=True)


st.title("Food Loss & Food Balance")
st.caption("FAO Statistical Warehouse • Gold Layer (`food_loss_gold`)")

# ---------------------------------------------------------------- connection & one-time cache warm-up
try:
    with st.spinner("Loading FAO Gold warehouse (cached for 1 hour)..."):
        wh = load_in_memory_warehouse()
except Exception as e:  # noqa: BLE001
    st.error(f"Cannot read the Gold tables from Hive ({HIVE['host']}:{HIVE['port']}, database {HIVE['database']}).")
    st.code(str(e)[:1500])
    st.info("Check that HiveServer2 is up, that the database food_loss_gold exists, and that gold_model.py has run.")
    st.stop()

years = wh["years"]

# ---------------------------------------------------------------- sidebar (batched with st.form)
st.sidebar.title("Filters")
with st.sidebar.form("sidebar_filters"):
    y0, y1 = st.select_slider("Years", options=years, value=(years[0], years[-1]))
    min_rec = st.number_input("Minimum records for a ranking", min_value=1, value=20, step=5)
    sel_c = st.multiselect("Country (empty = all)", wh["countries"])
    sel_k = st.multiselect("Commodity (empty = all)", wh["commodities"])
    sel_s = st.multiselect("Supply-chain stage (empty = all)", wh["stages"])
    st.form_submit_button("Apply Filters", use_container_width=True)

st.sidebar.caption("Data: FAO. Filters apply to the Loss explorer; the years and countries also apply to the comparison page.")
if st.sidebar.button("Refresh data cache", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

# Tuples are hashable so @st.cache_data caches every unique filter state cleanly
sel_c_t = tuple(sel_c)
sel_k_t = tuple(sel_k)
sel_s_t = tuple(sel_s)

tab_over, tab_loss, tab_cmp, tab_bal, tab_dq = st.tabs(
    ["Overview", "Loss explorer", "Survey vs balance sheets", "Balance explorer", "Data quality"]
)

# ---------------------------------------------------------------- overview
with tab_over:
    fl_all = wh["fact_loss"]
    a, b, c_, d, e = st.columns(5)
    a.metric("Survey records", f"{int(fl_all['record_count'].sum()):,}")
    b.metric("Countries and regions", f"{int(fl_all['country_key'].nunique()):,}")
    c_.metric("Commodities", f"{int(fl_all['cpc_code'].nunique()):,}")
    d.metric("Years", f"{years[0]} to {years[-1]}")
    e.metric("Balance-sheet values", f"{wh['balance_count']:,}")
    st.markdown("")
    st.markdown(
        "**Two FAO sources, one warehouse.** The *food loss survey* reports what share of a crop was lost, by supply-chain stage. "
        "The *food balance sheets* record, for every country and food item, how much was produced, traded and lost. "
        "The pipeline cleans both, joins them on country (M49 code), year and food item, and stores them in a galaxy schema: "
        "two fact tables sharing three dimensions (country, item, year)."
    )
    st.markdown("**How to read the figures**")
    st.markdown(
        "- Survey loss percentages are the mean of the studies available, weighted by record count, **not** weighted by production.\n"
        "- Eleven survey countries (for example Japan and Sudan) are not in the balance-sheet file, so they cannot be compared.\n"
        "- An empty value in the balance sheets means *not reported*; it is never treated as zero."
    )

# ---------------------------------------------------------------- loss explorer
with tab_loss:
    st.subheader("Where is food lost? (survey)")
    views = compute_loss_views(y0, y1, int(min_rec), sel_c_t, sel_k_t, sel_s_t)

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Top 15 commodities by loss**")
        df = views["top_comm"]
        hbar(df, "commodity", "avg_loss_pct", "Average loss (%)", FAO_BLUE) if len(df) else st.info("No commodity has enough records for these filters.")
    with c2:
        st.markdown("**Top 15 countries by loss**")
        df = views["top_cty"]
        hbar(df, "country", "avg_loss_pct", "Average loss (%)", FAO_NAVY) if len(df) else st.info("No country has enough records for these filters.")

    c3, c4 = st.columns(2)
    with c3:
        st.markdown("**Trend by year**")
        df = views["by_year"]
        line(df, "year", "avg_loss_pct", "Average loss (%)", FAO_BLUE) if len(df) else st.info("No data for these filters.")
    with c4:
        st.markdown("**By supply-chain stage**")
        df = views["by_stage"]
        hbar(df, "stage", "avg_loss_pct", "Average loss (%)", FAO_GREEN) if len(df) else st.info("No data for these filters.")

    st.markdown("**Detail: records and collection methods behind each figure**")
    df = views["detail"]
    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
        column_config={
            "commodity": st.column_config.TextColumn("Commodity"),
            "stage": st.column_config.TextColumn("Supply-Chain Stage"),
            "records": st.column_config.NumberColumn("Records", format="%d"),
            "avg_loss_pct": st.column_config.NumberColumn("Average Loss", format="%.2f%%"),
            "min_pct": st.column_config.NumberColumn("Min Loss", format="%.2f%%"),
            "max_pct": st.column_config.NumberColumn("Max Loss", format="%.2f%%"),
            "methods": st.column_config.TextColumn("Methods"),
        },
    )
    st.download_button("Download this table (CSV)", df.to_csv(index=False).encode("utf-8"), "loss_detail.csv", "text/csv")

# ---------------------------------------------------------------- survey vs balance
with tab_cmp:
    st.subheader("Do the two sources agree?")
    st.caption("Survey loss % against the balance sheets' Losses divided by Production (x100), for the same country, item and year.")
    df = compute_comparison_view(y0, y1, sel_c_t)
    if len(df):
        st.metric("Comparable country-item-year rows", f"{len(df):,}")
        scatter = (
            alt.Chart(df)
            .mark_circle(opacity=0.55, color=FAO_BLUE)
            .encode(
                x=alt.X("balance_pct:Q", title="Balance sheets: losses / production (%)", scale=alt.Scale(type="symlog")),
                y=alt.Y("survey_pct:Q", title="Survey loss (%)"),
                tooltip=list(df.columns),
            )
        )
        st.altair_chart(scatter, use_container_width=True)
        st.markdown("**Largest differences** (check `survey_records`: few records make a weak comparison)")
        st.dataframe(
            df.sort_values("gap", ascending=False).head(50),
            use_container_width=True,
            hide_index=True,
            column_config={
                "country": st.column_config.TextColumn("Country"),
                "item": st.column_config.TextColumn("Item"),
                "year": st.column_config.NumberColumn("Year", format="%d"),
                "survey_pct": st.column_config.NumberColumn("Survey Loss", format="%.2f%%"),
                "balance_pct": st.column_config.NumberColumn("Balance Loss", format="%.2f%%"),
                "survey_records": st.column_config.NumberColumn("Survey Records", format="%d"),
                "gap": st.column_config.NumberColumn("Gap (pp)", format="%.2f%%"),
            },
        )
        st.caption(
            "Values above 100% occur when losses on imported stock exceed domestic production. "
            "The two measures are not defined the same way, so a gap is a reason to look closer, not proof that one source is wrong."
        )
    else:
        st.info("No comparable rows for these filters.")

# ---------------------------------------------------------------- balance explorer (isolated fragment)
@st.fragment
def render_balance_explorer():
    st.subheader("Food balance sheets")
    cty = wh["dim_country"]
    cty = cty[cty["in_balance"].astype(bool) & (~cty["is_aggregate"].astype(bool))].sort_values("country_name")
    itm = wh["dim_item"]
    itm = itm[itm["item_key"] != -1].sort_values("item_name")
    els = wh["balance_elements"]

    b1, b2, b3 = st.columns(3)
    c_name = b1.selectbox("Country", cty["country_name"].tolist(), index=0, key="bal_country")
    show_groups = b2.checkbox("Include group totals (Grand Total ...)", value=False, key="bal_groups")
    items = itm if show_groups else itm[~itm["is_group_total"].astype(bool)]
    i_name = b2.selectbox("Food item", items["item_name"].tolist(), index=0, key="bal_item")
    el_labels = (els["element"] + " (" + els["unit"] + ")").tolist()
    e_label = b3.selectbox("Measure", el_labels, index=0, key="bal_measure")

    ck = int(cty.loc[cty["country_name"] == c_name, "country_key"].iloc[0])
    ik = int(items.loc[items["item_name"] == i_name, "item_key"].iloc[0])
    erow = els.iloc[el_labels.index(e_label)]

    df = get_balance_series(ck, ik, int(erow["element_code"]))
    if len(df):
        line(df, "year", "value", f"{erow['element']} ({erow['unit']})", FAO_GREEN)
        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "year": st.column_config.NumberColumn("Year", format="%d"),
                "value": st.column_config.NumberColumn(f"{erow['element']} ({erow['unit']})", format="%.2f"),
            },
        )
    else:
        st.info("No reported values for this combination (an empty value means not reported, not zero).")


with tab_bal:
    render_balance_explorer()

# ---------------------------------------------------------------- data quality
with tab_dq:
    st.subheader("What was left out, and why")
    st.markdown("Nothing is deleted silently: every source row is either in a table or in a quarantine table with a reason code.")
    st.markdown("**Rows kept out of the Gold facts** (cached from the `rejects` table)")
    st.dataframe(wh["rejects_summary"], use_container_width=True, hide_index=True)
    st.caption("AGGREGATE_AREA: World, continents and regions are removed so countries are not counted twice. They stay flagged in the country dimension.")
    st.markdown("**Rows kept out of Silver** (figures from the pipeline check of 21 Nov 2026)")
    st.table(pd.DataFrame([
        {"table": "Food loss survey", "in Silver": "17,178", "in quarantine": "102", "reason": "exact duplicate rows"},
        {"table": "Food balance sheets", "in Silver": "4,820,497", "in quarantine": "410,883", "reason": "empty value (not reported)"},
        {"table": "Commodity map", "in Silver": "159", "in quarantine": "15", "reason": "CPC code with no FBS item"},
    ]))

# ---------------------------------------------------------------- floating chatbot widget (Gemini)
ALLOWED_TABLES = {"dim_date", "dim_country", "dim_item", "fact_food_loss", "fact_food_balance", "loss_vs_balance", "rejects"}
FORBIDDEN = re.compile(r"\b(insert|update|delete|drop|alter|create|truncate|grant|revoke|merge|load|set|export|import|with)\b", re.I)
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.8-flash")
FALLBACK_MODELS = [
    GEMINI_MODEL,
    "gemini-3.7-flash",
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
]

SYSTEM = """You write ONE HiveQL SELECT statement that answers a question about food loss, using ONLY these tables
(database food_loss_gold). Return only the SQL: no explanation, no code fences, no semicolon.

dim_date(year int, decade int)
dim_country(country_key int [M49 code], area_code int, country_name string, in_survey boolean, in_balance boolean, is_aggregate boolean)
dim_item(item_key int [FBS item code; -1 means Unmapped], item_name string, is_group_total boolean)
fact_food_loss(country_key int, item_key int, cpc_code string, commodity string, year int, food_supply_stage string,
  record_count bigint, mean_loss double, median_loss double, min_loss double, max_loss double, methods string)
  -- survey loss in percent (0 to 100). One row = country x commodity x year x supply-chain stage.
fact_food_balance(country_key int, item_key int, element_code int, element string, unit string, year int, value double)
  -- FAO food balance values. element_code 5511 = Production, 5123 = Losses (both in 1000 tonnes). Units differ per element.
loss_vs_balance(country_key int, item_key int, year int, survey_loss_pct double, survey_records bigint,
  fbs_losses double, fbs_production double, fbs_loss_pct double)
  -- survey loss % next to balance-sheet Losses / Production x 100, only where both sources have data.
rejects(source string, reason_code string, raw_json string, run_ts timestamp)  -- rows kept out of the facts

Join keys: country_key = dim_country.country_key, item_key = dim_item.item_key, year = dim_date.year.
Rules:
- An average survey loss must be weighted: SUM(mean_loss * record_count) / SUM(record_count). Round to 2 decimals.
- When summing fact_food_balance over items, join dim_item and use is_group_total = false (group totals double count).
- The facts contain no aggregate areas (World, regions); use dim_country.country_name for names (LIKE for partial names).
- Empty balance values are not stored; never treat a missing value as zero.
- Always include a LIMIT (at most 100 rows). Use clear column aliases."""


def clean_sql(text: str) -> str:
    t = re.sub(r"^```(?:sql)?|```$", "", text.strip(), flags=re.M).strip()
    return t.rstrip(";").strip()


def check_sql(sql: str):
    """Read-only guard: one SELECT, only the Gold tables. Returns a message when the query is refused."""
    if not re.match(r"^select\b", sql, re.I):
        return "Only a SELECT statement is allowed."
    if ";" in sql:
        return "Only one statement is allowed."
    bad = FORBIDDEN.search(sql)
    if bad:
        return f"The keyword '{bad.group(0)}' is not allowed."
    for t in re.findall(r"\b(?:from|join)\s+([A-Za-z_][\w.]*)", sql, re.I):
        if t.split(".")[-1].lower() not in ALLOWED_TABLES:
            return f"The table '{t}' is not allowed."
    return None


@st.cache_data(ttl=3600, show_spinner=False)
def cached_gemini(api_key: str, prompt: str, system: str) -> str:
    from google import genai
    from google.genai import types

    client = genai.Client(api_key=api_key)
    last_error = None

    for model_name in dict.fromkeys(FALLBACK_MODELS):
        for attempt in range(3):
            try:
                resp = client.models.generate_content(
                    model=model_name,
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        system_instruction=system,
                        temperature=0,
                    ),
                )
                if not resp.text:
                    raise ValueError("Gemini returned an empty response.")
                return resp.text
            except Exception as e:  # noqa: BLE001
                last_error = e
                error = str(e)
                if not any(code in error for code in ["503", "429", "500", "502", "404", "UNAVAILABLE"]):
                    raise
                if attempt < 2:
                    time.sleep(2 ** (attempt + 1))

    raise RuntimeError(f"All Gemini models failed after retries. Last error: {last_error}")


@st.fragment
def render_floating_chatbot():
    with st.popover("💬 Ask the data"):
        hdr_l, hdr_r = st.columns([4, 1])
        hdr_l.markdown("### 💬 Ask the Data")
        if hdr_r.button("Clear", key="clear_chat", use_container_width=True):
            st.session_state["chat_history"] = []
            st.rerun(scope="fragment")

        st.caption("Ask in plain language—generates one read-only HiveQL query on the Gold tables.")

        api_key = os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY")
        if not api_key:
            st.warning("Put GEMINI_API_KEY in the .env file and restart the container.")
            return

        if "chat_history" not in st.session_state:
            st.session_state["chat_history"] = []

        explain = st.checkbox("Explain results in words", value=True, key="chat_explain")

        examples = [
            "Top 10 commodities by loss?",
            "How does loss change by year?",
            "Highest loss supply stage?",
            "Top lost crops in Egypt?",
        ]
        chip_cols = st.columns(2)
        queued_prompt = None
        for i, ex in enumerate(examples):
            if chip_cols[i % 2].button(ex, key=f"chip_{i}", use_container_width=True):
                queued_prompt = ex

        chat_box = st.container(height=360)
        with chat_box:
            if not st.session_state["chat_history"]:
                with st.chat_message("assistant"):
                    st.markdown("Hi! Ask me anything about the FAO Food Loss Survey or Food Balance Sheets, or pick a quick question above.")
            for msg in st.session_state["chat_history"]:
                with st.chat_message(msg["role"]):
                    if msg["role"] == "user":
                        st.markdown(msg["content"])
                    else:
                        if msg.get("error"):
                            st.error(msg["error"])
                        if msg.get("sql"):
                            with st.expander("View generated SQL", expanded=False):
                                st.code(msg["sql"], language="sql")
                        if msg.get("df") is not None:
                            df_res = msg["df"]
                            col_cfg = {
                                col: st.column_config.NumberColumn(col, format="%.2f%%")
                                for col in df_res.columns
                                if "pct" in col.lower() or "percent" in col.lower()
                            }
                            st.dataframe(df_res, use_container_width=True, hide_index=True, column_config=col_cfg)
                        if msg.get("answer"):
                            st.info(msg["answer"])

        user_input = st.chat_input("Ask a question about the data...")
        prompt = queued_prompt or user_input

        if prompt:
            st.session_state["chat_history"].append({"role": "user", "content": prompt})
            with chat_box:
                with st.chat_message("user"):
                    st.markdown(prompt)

                with st.chat_message("assistant"):
                    try:
                        with st.spinner("Generating SQL and querying Hive..."):
                            sql = clean_sql(cached_gemini(api_key, prompt, SYSTEM))
                            refusal = check_sql(sql)
                            if refusal:
                                err_msg = f"Query refused: {refusal}"
                                st.error(err_msg)
                                st.code(sql, language="sql")
                                st.session_state["chat_history"].append({"role": "assistant", "error": err_msg, "sql": sql})
                                return

                            try:
                                df = q(f"SELECT * FROM ({sql}) t LIMIT 500")
                            except Exception as e:  # noqa: BLE001
                                retry_prompt = f"{prompt}\n\nYour previous query failed with this error:\n{str(e)[:600]}\nWrite a corrected query."
                                sql = clean_sql(cached_gemini(api_key, retry_prompt, SYSTEM))
                                refusal = check_sql(sql)
                                if refusal:
                                    raise RuntimeError(refusal)
                                df = q(f"SELECT * FROM ({sql}) t LIMIT 500")

                        with st.expander("View generated SQL", expanded=False):
                            st.code(sql, language="sql")

                        col_cfg = {
                            col: st.column_config.NumberColumn(col, format="%.2f%%")
                            for col in df.columns
                            if "pct" in col.lower() or "percent" in col.lower()
                        }
                        st.dataframe(df, use_container_width=True, hide_index=True, column_config=col_cfg)

                        answer = None
                        if explain and len(df):
                            with st.spinner("Summarizing..."):
                                explain_prompt = (
                                    f"Question: {prompt}\nSQL: {sql}\nFirst rows (CSV):\n{df.head(20).to_csv(index=False)}\n"
                                    "Answer the question in at most 3 sentences using only these rows. Do not invent numbers."
                                )
                                answer = cached_gemini(api_key, explain_prompt, "You explain data results briefly and honestly.")
                            st.info(answer)

                        st.session_state["chat_history"].append({
                            "role": "assistant",
                            "sql": sql,
                            "df": df,
                            "answer": answer,
                        })
                    except Exception as e:  # noqa: BLE001
                        err_msg = f"Could not answer: {str(e)[:500]}"
                        st.error(err_msg)
                        st.session_state["chat_history"].append({"role": "assistant", "error": err_msg})


render_floating_chatbot()

st.divider()
st.caption("Source: FAO (Food Loss survey and Food Balance Sheets). Project: IngestX, Digital Egypt Pioneers.")