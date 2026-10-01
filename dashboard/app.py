"""RTV survey operations & program dashboard (Streamlit on Databricks SQL).

Reads only Gold tables. Runs locally (`make dashboard`) with DATABRICKS_HOST /
DATABRICKS_HTTP_PATH / DATABRICKS_TOKEN, or as a Databricks App (app.yaml),
where the SDK picks up the app's service-principal credentials automatically.

Colour encodes survey cycle only, everywhere (Baseline blue, Year 1 orange,
Year 2 aqua - a colour-blind-safe trio). Every chart has a table view.
"""
from __future__ import annotations

import os

import pandas as pd
import plotly.express as px
import streamlit as st

CATALOG = os.environ.get("UC_CATALOG", "rtv")
GOLD = f"{CATALOG}.gold"
CYCLE_ORDER = ["Baseline", "Year 1 follow-up", "Year 2 follow-up"]
CYCLE_COLORS = {"Baseline": "#2a78d6", "Year 1 follow-up": "#eb6834", "Year 2 follow-up": "#1baf7a"}
AGE_ORDER = ["Under 18", "18-24", "25-34", "35-44", "45-54", "55-64", "65+", "Unknown"]

st.set_page_config(page_title="RTV Survey Pipeline Dashboard", layout="wide")


# --------------------------------------------------------------------- data
@st.cache_resource
def _connection():
    from databricks import sql
    from databricks.sdk.core import Config

    cfg = Config()   # env vars locally; service principal inside Databricks Apps
    host = cfg.host.removeprefix("https://").rstrip("/")
    http_path = os.environ.get("DATABRICKS_HTTP_PATH") or \
        f"/sql/1.0/warehouses/{os.environ['DATABRICKS_WAREHOUSE_ID']}"
    return sql.connect(server_hostname=host, http_path=http_path,
                       credentials_provider=lambda: cfg.authenticate)


@st.cache_data(ttl=600, show_spinner=False)
def run_query(query: str) -> pd.DataFrame:
    with _connection().cursor() as cur:
        cur.execute(query)
        return cur.fetchall_arrow().to_pandas()


def load() -> dict[str, pd.DataFrame]:
    cycles = run_query(f"select survey_cycle_key, cycle_label, cycle_order from {GOLD}.dim_survey_cycle")
    data = {
        "ops": run_query(f"select * from {GOLD}.rpt_field_operations"),
        "daily": run_query(f"select * from {GOLD}.rpt_field_operations_daily"),
        "program": run_query(f"select * from {GOLD}.rpt_program_summary"),
        "cohort": run_query(f"select * from {GOLD}.rpt_longitudinal_cohort"),
    }
    label = dict(zip(cycles.survey_cycle_key, cycles.cycle_label))
    for df in data.values():
        if "survey_cycle_key" in df:
            df["cycle"] = df["survey_cycle_key"].map(label).fillna(df["survey_cycle_key"])
    return data


def style(fig, height=340):
    fig.update_layout(height=height, margin=dict(l=8, r=8, t=40, b=8),
                      legend_title_text="", plot_bgcolor="rgba(0,0,0,0)",
                      font=dict(size=13), hoverlabel=dict(font_size=13))
    fig.update_yaxes(gridcolor="rgba(128,128,128,0.18)", zeroline=False)
    fig.update_xaxes(showgrid=False)
    if fig.data and fig.data[0].type == "bar":
        fig.update_traces(marker_line_width=0)
    return fig


def table(df: pd.DataFrame, label="Show data"):
    with st.expander(label):
        st.dataframe(df, hide_index=True, use_container_width=True)


def rate(df: pd.DataFrame, by: list[str]) -> pd.DataFrame:
    """Roll up a tidy metric: sum(numerator) / sum(denominator), never avg of rates."""
    out = df.groupby(by, as_index=False)[["numerator", "denominator"]].sum()
    out["rate_pct"] = (100 * out["numerator"] / out["denominator"]).round(1)
    return out


# ----------------------------------------------------------------- layout
st.title("RTV household survey: field operations & program summary")
st.caption("Three-wave SurveyCTO cohort · Gold layer on Databricks Unity Catalog")

try:
    d = load()
except Exception as exc:   # surface config problems instead of a stack trace
    st.error(f"Could not read the Gold tables in `{GOLD}`: {exc}")
    st.stop()

ops = d["ops"].sort_values("cycle_order")
program = d["program"]

with st.sidebar:
    st.header("Filters")
    cycles = st.multiselect("Survey cycle", CYCLE_ORDER, default=CYCLE_ORDER)
    districts = sorted(program.loc[~program.district.isin(["All", "Unknown"]), "district"].unique())
    pick_districts = st.multiselect("District", districts, default=districts)

ops_f = ops[ops.cycle.isin(cycles)]
total_hh = int(ops_f.deduplicated_households.sum())

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Raw submissions", f"{int(ops_f.raw_rows.sum()):,}")
k2.metric("Households (deduplicated)", f"{total_hh:,}")
k3.metric("Duplicates removed", f"{int(ops_f.duplicate_submissions_removed.sum()):,}")
k4.metric("Conflicting duplicates", f"{int(ops_f.conflicting_duplicate_households.sum()):,}",
          help="Duplicate submissions for one household ID that disagree on head sex or age (>2 yrs)")
k5.metric("Median interview", f"{ops_f.median_interview_duration_min.median():.0f} min")

tab_ops, tab_prog, tab_long, tab_def = st.tabs(
    ["Field operations", "Program summary", "Longitudinal", "Metric definitions"])

# ------------------------------------------------------------ field ops
with tab_ops:
    st.subheader("Submission volume over time")
    daily = d["daily"]
    daily = daily[daily.cycle.isin(cycles)]
    vol = daily.groupby(["cycle", "submission_date"], as_index=False)[["valid_submissions", "kept_submissions"]].sum()
    vol["submission_date"] = pd.to_datetime(vol["submission_date"])
    # Cycles are years apart: one shared time axis would be mostly empty, so
    # each cycle gets its own panel with an independent date range.
    fig = px.bar(vol, x="submission_date", y="valid_submissions", color="cycle",
                 facet_col="cycle", facet_col_spacing=0.04,
                 category_orders={"cycle": CYCLE_ORDER}, color_discrete_map=CYCLE_COLORS,
                 labels={"valid_submissions": "Submissions", "submission_date": ""})
    fig.update_xaxes(matches=None, tickformat="%d %b")
    fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
    st.plotly_chart(style(fig).update_layout(showlegend=False), use_container_width=True, key="chart_1")
    table(vol)

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Deduplication impact")
        dd = ops_f.melt(id_vars="cycle", value_vars=["valid_submissions", "deduplicated_households"],
                        var_name="stage", value_name="count")
        dd["stage"] = dd["stage"].map({"valid_submissions": "Valid submissions",
                                       "deduplicated_households": "After dedup (households)"})
        fig = px.bar(dd, x="stage", y="count", color="cycle", barmode="group", text="count",
                     category_orders={"cycle": CYCLE_ORDER}, color_discrete_map=CYCLE_COLORS,
                     labels={"stage": "", "count": "Rows"})
        fig.update_traces(texttemplate="%{text:,}", textposition="outside")
        st.plotly_chart(style(fig), use_container_width=True, key="chart_2")
        table(ops_f[["cycle", "raw_rows", "rejected_rows", "valid_submissions", "deduplicated_households",
                     "duplicate_submissions_removed", "dedup_impact_pct", "duplicate_household_rate_pct",
                     "conflicting_duplicate_households"]])
    with c2:
        st.subheader("Interview status mix")
        status = daily.groupby(["cycle", "status_label"], as_index=False)["kept_submissions"].sum()
        fig = px.bar(status, x="status_label", y="kept_submissions", color="cycle", barmode="group",
                     text="kept_submissions", category_orders={"cycle": CYCLE_ORDER},
                     color_discrete_map=CYCLE_COLORS,
                     labels={"status_label": "", "kept_submissions": "Households"})
        fig.update_traces(texttemplate="%{text:,}", textposition="outside")
        st.plotly_chart(style(fig), use_container_width=True, key="chart_3")
        st.info("Every exported submission has status = respondent found. The exports contain only "
                "completed interviews, so the status mix cannot show non-response; see Longitudinal "
                "for follow-up rates against the baseline cohort.")

    c3, c4 = st.columns(2)
    with c3:
        st.subheader("Location completeness")
        loc = ops_f[["cycle", "missing_location_rate_pct", "missing_gps_rate_pct", "households_missing_location"]]
        fig = px.bar(loc, x="cycle", y="missing_location_rate_pct", color="cycle", text="missing_location_rate_pct",
                     category_orders={"cycle": CYCLE_ORDER}, color_discrete_map=CYCLE_COLORS,
                     labels={"cycle": "", "missing_location_rate_pct": "Missing admin location (%)"})
        fig.update_traces(texttemplate="%{text:.2f}%", textposition="outside")
        st.plotly_chart(style(fig).update_layout(showlegend=False), use_container_width=True, key="chart_4")
        st.caption("Missing = district, subcounty, parish or village blank. GPS exists only in the baseline "
                   "export, so a GPS-based rate is shown for baseline only (table).")
        table(loc)
    with c4:
        st.subheader("Interview duration")
        dur = ops_f.melt(id_vars="cycle", value_vars=["median_interview_duration_min", "avg_interview_duration_min"],
                         var_name="stat", value_name="minutes")
        dur["stat"] = dur["stat"].map({"median_interview_duration_min": "Median",
                                       "avg_interview_duration_min": "Mean"})
        fig = px.bar(dur, x="stat", y="minutes", color="cycle", barmode="group", text="minutes",
                     category_orders={"cycle": CYCLE_ORDER}, color_discrete_map=CYCLE_COLORS,
                     labels={"stat": "", "minutes": "Minutes"})
        fig.update_traces(texttemplate="%{text:.0f}", textposition="outside")
        st.plotly_chart(style(fig), use_container_width=True, key="chart_5")
        st.caption("Mean sits above median: some forms stay open for hours (max ~12.7 h), so the median is the "
                   "better operational figure.")

# ------------------------------------------------------------- program
with tab_prog:
    prog = program[program.cycle.isin(cycles) & program.district.isin(pick_districts)]
    st.subheader("Completion and consent rate by district and month")
    rates = prog[prog.metric_name.isin(["completion_rate", "consent_rate"])]
    by_dm = rate(rates, ["metric_name", "cycle", "district", "submission_month"])
    by_dm["metric"] = by_dm["metric_name"].map({"completion_rate": "Completion rate (%)",
                                                "consent_rate": "Consent rate (%)"})
    pivot = by_dm.pivot_table(index=["cycle", "district", "submission_month"], columns="metric",
                              values="rate_pct").reset_index()
    counts = by_dm[by_dm.metric_name == "completion_rate"][["cycle", "district", "submission_month", "denominator"]]
    pivot = pivot.merge(counts.rename(columns={"denominator": "households"}),
                        on=["cycle", "district", "submission_month"])
    st.dataframe(pivot, hide_index=True, use_container_width=True)

    st.subheader("Households interviewed by district, compared across cycles")
    hh = rate(rates[rates.metric_name == "completion_rate"], ["cycle", "district"])
    fig = px.bar(hh, x="district", y="denominator", color="cycle", barmode="group", text="denominator",
                 category_orders={"cycle": CYCLE_ORDER}, color_discrete_map=CYCLE_COLORS,
                 labels={"district": "", "denominator": "Households"},
                 hover_data={"rate_pct": True})
    fig.update_traces(texttemplate="%{text:,}", textposition="outside")
    st.plotly_chart(style(fig), use_container_width=True, key="chart_6")
    table(hh.rename(columns={"numerator": "completed", "denominator": "households",
                             "rate_pct": "completion_rate_pct"}))

    st.subheader("Demographics of completed and consented households (household head)")
    demo = prog[prog.metric_name == "completed_and_consented"].groupby(
        ["cycle", "hhh_sex", "hhh_age_band"], as_index=False)["numerator"].sum()
    sexes = [s for s in ["Male", "Female", "Unknown"] if s in set(demo.hhh_sex)]
    fig = px.bar(demo, x="hhh_age_band", y="numerator", color="cycle", barmode="group",
                 facet_col="hhh_sex", category_orders={"cycle": CYCLE_ORDER, "hhh_age_band": AGE_ORDER,
                                                        "hhh_sex": sexes},
                 color_discrete_map=CYCLE_COLORS,
                 labels={"hhh_age_band": "Age band", "numerator": "Households"})
    fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
    st.plotly_chart(style(fig, 360), use_container_width=True, key="chart_7")
    table(demo.rename(columns={"numerator": "households"}))

# ---------------------------------------------------------- longitudinal
with tab_long:
    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Households observed in 1, 2 or 3 cycles")
        obs = program[program.metric_name == "households_by_cycles_observed"].copy()
        n = obs["segment"].str.extract(r"(\d)")[0]
        obs["cycles observed"] = n + " of 3 cycles"
        fig = px.bar(obs.assign(n=n).sort_values("n"), x="cycles observed", y="numerator", text="metric_value",
                     labels={"numerator": "Households", "cycles observed": ""},
                     color_discrete_sequence=["#2a78d6"])
        fig.update_xaxes(type="category")
        fig.update_traces(texttemplate="%{text:.1f}%", textposition="outside")
        st.plotly_chart(style(fig), use_container_width=True, key="chart_8")
        table(d["cohort"].sort_values("households", ascending=False), "Presence patterns")
    with c2:
        st.subheader("Baseline cohort re-interviewed, by district")
        ret = program[(program.metric_name == "baseline_retention_rate") & program.district.isin(pick_districts)]
        ret = rate(ret, ["cycle", "district"])
        fig = px.bar(ret, x="district", y="rate_pct", color="cycle", barmode="group", text="rate_pct",
                     category_orders={"cycle": CYCLE_ORDER}, color_discrete_map=CYCLE_COLORS,
                     labels={"district": "Baseline district", "rate_pct": "Re-interviewed (%)"})
        fig.update_traces(texttemplate="%{text:.0f}%", textposition="outside")
        st.plotly_chart(style(fig), use_container_width=True, key="chart_9")
        table(ret.rename(columns={"numerator": "re_interviewed", "denominator": "baseline_households"}))
    st.info("The cohort is not closed: Rubanda households first appear in Year 1 and many Year 1/Year 2 "
            "households were never in the baseline export. 'Observed in 1 cycle' therefore mixes attrition "
            "with later enrolment; baseline retention is the like-for-like follow-up measure.")

# ----------------------------------------------------------- definitions
with tab_def:
    st.markdown("""
| Metric | Formula | Denominator / notes |
|---|---|---|
| Raw submissions | rows in the latest Bronze batch | per cycle |
| Duplicate household rate | households with >1 submission / deduplicated households | within cycle |
| Dedup impact | (valid submissions − deduplicated households) / valid submissions | within cycle |
| Conflicting duplicate | duplicates for one ID that disagree on head sex or age by >2 yrs | flagged, latest still kept |
| Missing location rate | households missing district, subcounty, parish or village / households | GPS only exists in baseline |
| Avg / median duration | SurveyCTO `duration` of the kept submission, minutes | median preferred (long open forms) |
| Completion rate | status = respondent found / deduplicated households | 100% by construction: exports hold completed interviews only |
| Consent rate | consent_1 = Yes / deduplicated households | 100% by construction, same reason |
| Baseline retention | baseline households seen again in the cycle / baseline households | by baseline district |
| Households by cycles observed | households in N cycles / all distinct households | cohort is open (see Longitudinal) |
| Consent change (pp) | Year 2 consent rate − baseline consent rate | matched households only |
""")
