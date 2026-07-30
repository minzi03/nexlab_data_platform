"""
NYC TLC Trip Analytics Dashboard
/ Bảng điều khiển phân tích chuyến đi NYC TLC

Queries Gold layer via Trino to answer business questions about NYC taxi trip data.

Business Questions:
1. What are the daily revenue trends?
2. Which zones generate the most revenue?
3. What are the peak demand hours?
"""

import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st
from trino.dbapi import connect as trino_connect

# ─── Config ───────────────────────────────────────────────────────────────────
TRINO_HOST = os.getenv("TRINO_HOST", "localhost")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))
TRINO_USER = os.getenv("TRINO_USER", "nexlab")
PG_HOST = os.getenv("PG_HOST", "postgres")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_USER = os.getenv("PG_USER", "nexlab")
PG_PASS = os.getenv("PG_PASS", "nexlab_secret_2026")
PG_DB = os.getenv("PG_DB", "nexlab_airflow")

# ─── Translations ────────────────────────────────────────────────────────────
T = {
    "vi": {
        # Page
        "page_title": "Phân tích chuyến đi NYC TLC",
        # Sidebar
        "sidebar_title": "🚕 Phân tích NYC TLC",
        "lang_label": "Ngôn ngữ",
        "date_label": "Ngày kinh doanh",
        # Header
        "main_title": "🚕 Bảng điều khiển phân tích chuyến đi NYC TLC",
        "platform": "Nền tảng dữ liệu",
        "platform_val": "Iceberg Lakehouse qua Trino",
        "business_date": "Ngày kinh doanh",
        "pipeline": "Pipeline",
        "pipeline_val": "Bronze → Silver → Gold (Kiến trúc Medallion)",
        # KPI
        "kpi_trips": "Tổng chuyến đi",
        "kpi_revenue": "Tổng doanh thu",
        "kpi_fare": "Giá vé trung bình",
        "kpi_tip": "Tiền boa trung bình",
        "kpi_error": "Không thể tải dữ liệu KPI",
        # Q1
        "q1_title": "📊 Câu hỏi 1: Xu hướng doanh thu hàng ngày",
        "q1_desc": "*Doanh thu taxi và số lượng chuyến đi thay đổi theo thời gian như thế nào?*",
        "q1_chart_title": "Chuyến đi vs Doanh thu hàng ngày",
        "q1_trips_name": "Tổng chuyến đi",
        "q1_revenue_name": "Tổng doanh thu ($)",
        "q1_xaxis": "Ngày",
        "q1_yaxis_trips": "Số chuyến đi",
        "q1_yaxis_revenue": "Doanh thu ($)",
        "q1_expand": "Xem dữ liệu gốc",
        "q1_error": "Lỗi tải dữ liệu doanh thu hàng ngày",
        # Q2
        "q2_title": "🗺️ Câu hỏi 2: Doanh thu theo khu vực",
        "q2_desc": "*Khu vực taxi nào tạo ra nhiều doanh thu và chuyến đi nhất?*",
        "q2_bar_title": "Top 10 khu vực theo doanh thu",
        "q2_zone": "Khu vực",
        "q2_revenue": "Doanh thu ($)",
        "q2_scatter_title": "Lượt đón vs Doanh thu theo khu vực",
        "q2_pickups": "Tổng lượt đón",
        "q2_expand": "Xem dữ liệu khu vực",
        "q2_error": "Lỗi tải dữ liệu khu vực",
        # Q3
        "q3_title": "⏰ Câu hỏi 3: Nhu cầu theo giờ trong ngày",
        "q3_desc": "*Giờ cao điểm là khi nào và nhu cầu thay đổi ra sao?*",
        "q3_bar_title": "Số chuyến đi theo giờ",
        "q3_hour": "Giờ",
        "q3_trips": "Số chuyến đi",
        "q3_line_title": "Giá vé trung bình theo giờ",
        "q3_fare": "Giá vé trung bình ($)",
        "q3_peak": "Giờ cao điểm",
        "q3_peak_with": "với",
        "q3_peak_trips": "chuyến đi",
        "q3_peak_fare": "giá vé trung bình",
        "q3_expand": "Xem dữ liệu theo giờ",
        "q3_error": "Lỗi tải dữ liệu theo giờ",
        # DQ
        "dq_title": "✅ Trạng thái chất lượng dữ liệu",
        "dq_total": "Tổng kiểm tra",
        "dq_pass": "Đạt",
        "dq_fail": "Không đạt",
        "dq_empty": "Chưa có kết quả DQ. Hãy chạy pipeline trước.",
        "dq_error": "Không thể tải kết quả DQ",
        # Footer
        "footer": "**Nexlab Data Platform** | Xây dựng bằng Spark + Iceberg + Trino + Streamlit | Dữ liệu: NYC TLC Trip Record Data",
    },
    "en": {
        # Page
        "page_title": "NYC TLC Trip Analytics",
        # Sidebar
        "sidebar_title": "🚕 NYC TLC Analytics",
        "lang_label": "Language",
        "date_label": "Business Date",
        # Header
        "main_title": "🚕 NYC TLC Trip Data Analytics Dashboard",
        "platform": "Data Platform",
        "platform_val": "Iceberg Lakehouse via Trino",
        "business_date": "Business Date",
        "pipeline": "Pipeline",
        "pipeline_val": "Bronze → Silver → Gold (Medallion Architecture)",
        # KPI
        "kpi_trips": "Total Trips",
        "kpi_revenue": "Total Revenue",
        "kpi_fare": "Avg Fare",
        "kpi_tip": "Avg Tip",
        "kpi_error": "Failed to load KPI data",
        # Q1
        "q1_title": "📊 Question 1: Daily Revenue Trends",
        "q1_desc": "*How do taxi revenue and trip count change over time?*",
        "q1_chart_title": "Trips vs Daily Revenue",
        "q1_trips_name": "Total Trips",
        "q1_revenue_name": "Total Revenue ($)",
        "q1_xaxis": "Date",
        "q1_yaxis_trips": "Trip Count",
        "q1_yaxis_revenue": "Revenue ($)",
        "q1_expand": "View Raw Data",
        "q1_error": "Failed to load daily revenue data",
        # Q2
        "q2_title": "🗺️ Question 2: Zone Revenue Performance",
        "q2_desc": "*Which taxi zones generate the most revenue and trips?*",
        "q2_bar_title": "Top 10 Zones by Revenue",
        "q2_zone": "Zone",
        "q2_revenue": "Revenue ($)",
        "q2_scatter_title": "Pickups vs Revenue by Zone",
        "q2_pickups": "Total Pickups",
        "q2_expand": "View Zone Data",
        "q2_error": "Failed to load zone data",
        # Q3
        "q3_title": "⏰ Question 3: Hourly Demand Patterns",
        "q3_desc": "*When are peak hours and how does demand change?*",
        "q3_bar_title": "Trips by Hour",
        "q3_hour": "Hour",
        "q3_trips": "Trip Count",
        "q3_line_title": "Avg Fare by Hour",
        "q3_fare": "Avg Fare ($)",
        "q3_peak": "Peak Hour",
        "q3_peak_with": "with",
        "q3_peak_trips": "trips",
        "q3_peak_fare": "avg fare",
        "q3_expand": "View Hourly Data",
        "q3_error": "Failed to load hourly data",
        # DQ
        "dq_title": "✅ Data Quality Status",
        "dq_total": "Total Checks",
        "dq_pass": "Passed",
        "dq_fail": "Failed",
        "dq_empty": "No DQ results yet. Please run the pipeline first.",
        "dq_error": "Failed to load DQ results",
        # Footer
        "footer": "**Nexlab Data Platform** | Built with Spark + Iceberg + Trino + Streamlit | Data: NYC TLC Trip Record Data",
    },
}

st.set_page_config(
    page_title="NYC TLC Trip Analytics",
    page_icon="🚕",
    layout="wide",
)


# ─── Database Connections ─────────────────────────────────────────────────────
@st.cache_resource
def get_trino_connection():
    """Create and cache Trino connection."""
    return trino_connect(
        host=TRINO_HOST,
        port=TRINO_PORT,
        user=TRINO_USER,
        catalog="lakehouse",
        schema="gold",
    )


def query_trino(sql: str) -> pd.DataFrame:
    """Execute Trino query and return DataFrame."""
    conn = get_trino_connection()
    cursor = conn.cursor()
    cursor.execute(sql)
    columns = [desc[0] for desc in cursor.description]
    data = cursor.fetchall()
    cursor.close()
    return pd.DataFrame(data, columns=columns)


@st.cache_resource
def get_pg_connection():
    """Create and cache PostgreSQL connection."""
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASS,
        dbname=PG_DB,
    )


def query_pg(sql: str) -> pd.DataFrame:
    """Execute PostgreSQL query and return DataFrame."""
    conn = get_pg_connection()
    df = pd.read_sql_query(sql, conn)
    conn.close()
    return df


# ─── Sidebar ─────────────────────────────────────────────────────────────────
st.sidebar.title("🚕 NYC TLC Analytics")
st.sidebar.markdown("---")

# Language selector
lang = st.sidebar.radio("🌐 Language / Ngôn ngữ", ["English", "Vietnamese"], index=0)
lang_code = "en" if lang == "English" else "vi"
t = T[lang_code]

st.sidebar.title(t["sidebar_title"])

# Date filter
cob_dt = st.sidebar.date_input(
    t["date_label"],
    value=pd.Timestamp("2023-12-31"),
    max_value=pd.Timestamp("2023-12-31"),
)
cob_dt_str = cob_dt.strftime("%Y-%m-%d")

# ─── Header ──────────────────────────────────────────────────────────────────
st.title(t["main_title"])
st.markdown(f"""
**{t["platform"]}:** {t["platform_val"]}
**{t["business_date"]}:** {cob_dt_str}
**{t["pipeline"]}:** {t["pipeline_val"]}
""")

# ─── KPI Metrics ─────────────────────────────────────────────────────────────
try:
    kpi_sql = f"""
    SELECT
        SUM(total_trips) as total_trips,
        SUM(total_revenue) as total_revenue,
        AVG(avg_fare) as avg_fare,
        AVG(avg_tip) as avg_tip
    FROM lakehouse.gold.mart_daily_revenue
    WHERE cob_dt = DATE '{cob_dt_str}'
    """
    kpi_df = query_trino(kpi_sql)

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric(t["kpi_trips"], f"{kpi_df['total_trips'].iloc[0]:,.0f}")
    with col2:
        st.metric(t["kpi_revenue"], f"${kpi_df['total_revenue'].iloc[0]:,.0f}")
    with col3:
        st.metric(t["kpi_fare"], f"${kpi_df['avg_fare'].iloc[0]:.2f}")
    with col4:
        st.metric(t["kpi_tip"], f"${kpi_df['avg_tip'].iloc[0]:.2f}")

    st.markdown("---")
except Exception as e:
    st.warning(f"{t['kpi_error']}: {e}")

# ─── Question 1: Daily Revenue Trends ───────────────────────────────────────
st.header(t["q1_title"])
st.markdown(t["q1_desc"])

try:
    revenue_sql = f"""
    SELECT
        trip_date,
        total_trips,
        total_revenue,
        avg_fare,
        avg_tip
    FROM lakehouse.gold.mart_daily_revenue
    WHERE cob_dt = DATE '{cob_dt_str}'
    ORDER BY trip_date
    """
    revenue_df = query_trino(revenue_sql)

    fig = go.Figure()

    fig.add_trace(
        go.Bar(
            x=revenue_df["trip_date"],
            y=revenue_df["total_trips"],
            name=t["q1_trips_name"],
            marker_color="steelblue",
            yaxis="y",
        )
    )

    fig.add_trace(
        go.Scatter(
            x=revenue_df["trip_date"],
            y=revenue_df["total_revenue"],
            name=t["q1_revenue_name"],
            line=dict(color="orange", width=2),
            yaxis="y2",
        )
    )

    fig.update_layout(
        title=t["q1_chart_title"],
        xaxis_title=t["q1_xaxis"],
        yaxis=dict(title=t["q1_yaxis_trips"], side="left"),
        yaxis2=dict(title=t["q1_yaxis_revenue"], side="right", overlaying="y"),
        legend=dict(x=0.01, y=0.99),
        height=400,
    )
    st.plotly_chart(fig, width="stretch")

    with st.expander(t["q1_expand"]):
        st.dataframe(revenue_df, width="stretch")

except Exception as e:
    st.error(f"{t['q1_error']}: {e}")

# ─── Question 2: Zone Revenue Performance ───────────────────────────────────
st.header(t["q2_title"])
st.markdown(t["q2_desc"])

try:
    zone_sql = f"""
    SELECT
        z.zone_name,
        z.borough,
        SUM(s.total_pickups) as total_pickups,
        SUM(s.total_revenue) as total_revenue,
        AVG(s.avg_fare) as avg_fare
    FROM lakehouse.gold.mart_zone_stats s
    JOIN lakehouse.silver.dim_zones z ON s.zone_id = z.zone_id
    WHERE s.cob_dt = DATE '{cob_dt_str}'
    GROUP BY z.zone_name, z.borough
    ORDER BY total_revenue DESC
    LIMIT 20
    """
    zone_df = query_trino(zone_sql)

    col1, col2 = st.columns(2)

    with col1:
        fig_bar = px.bar(
            zone_df.head(10),
            x="zone_name",
            y="total_revenue",
            color="borough",
            title=t["q2_bar_title"],
            labels={"zone_name": t["q2_zone"], "total_revenue": t["q2_revenue"]},
        )
        fig_bar.update_layout(height=400, xaxis_tickangle=45)
        st.plotly_chart(fig_bar, width="stretch")

    with col2:
        fig_scatter = px.scatter(
            zone_df,
            x="total_pickups",
            y="total_revenue",
            size="avg_fare",
            color="borough",
            hover_name="zone_name",
            title=t["q2_scatter_title"],
            labels={"total_pickups": t["q2_pickups"], "total_revenue": t["q2_revenue"]},
        )
        fig_scatter.update_layout(height=400)
        st.plotly_chart(fig_scatter, width="stretch")

    with st.expander(t["q2_expand"]):
        st.dataframe(zone_df, width="stretch")

except Exception as e:
    st.error(f"{t['q2_error']}: {e}")

# ─── Question 3: Hourly Demand Patterns ─────────────────────────────────────
st.header(t["q3_title"])
st.markdown(t["q3_desc"])

try:
    hourly_sql = f"""
    SELECT
        hour_of_day,
        total_trips,
        avg_fare,
        avg_passengers
    FROM lakehouse.gold.mart_hourly_patterns
    WHERE cob_dt = DATE '{cob_dt_str}'
    ORDER BY hour_of_day
    """
    hourly_df = query_trino(hourly_sql)

    col1, col2 = st.columns(2)

    with col1:
        fig_hourly = px.bar(
            hourly_df,
            x="hour_of_day",
            y="total_trips",
            title=t["q3_bar_title"],
            labels={"hour_of_day": t["q3_hour"], "total_trips": t["q3_trips"]},
            color="total_trips",
            color_continuous_scale="Viridis",
        )
        fig_hourly.update_layout(height=400)
        st.plotly_chart(fig_hourly, width="stretch")

    with col2:
        fig_fare_hour = px.line(
            hourly_df,
            x="hour_of_day",
            y="avg_fare",
            title=t["q3_line_title"],
            labels={"hour_of_day": t["q3_hour"], "avg_fare": t["q3_fare"]},
            markers=True,
        )
        fig_fare_hour.update_layout(height=400)
        st.plotly_chart(fig_fare_hour, width="stretch")

    peak_hour = hourly_df.loc[hourly_df["total_trips"].idxmax()]
    st.info(
        f"**{t['q3_peak']}:** {int(peak_hour['hour_of_day'])}:00 {t['q3_peak_with']} "
        f"{int(peak_hour['total_trips']):,} {t['q3_peak_trips']} "
        f"({t['q3_peak_fare']}: ${peak_hour['avg_fare']:.2f})"
    )

    with st.expander(t["q3_expand"]):
        st.dataframe(hourly_df, width="stretch")

except Exception as e:
    st.error(f"{t['q3_error']}: {e}")

# ─── Data Quality Status ────────────────────────────────────────────────────
st.header(t["dq_title"])

try:
    dq_sql = f"""
    SELECT
        check_name,
        check_type,
        status,
        expected_value,
        actual_value,
        created_at as run_timestamp
    FROM ops.dq_check_result
    WHERE cob_dt = '{cob_dt_str}'
    ORDER BY created_at DESC
    LIMIT 20
    """
    dq_df = query_pg(dq_sql)

    if not dq_df.empty:
        passed = (dq_df["status"] == "PASS").sum()
        failed = (dq_df["status"] == "FAIL").sum()
        total = len(dq_df)

        col1, col2, col3 = st.columns(3)
        with col1:
            st.metric(t["dq_total"], total)
        with col2:
            st.metric(t["dq_pass"], passed, delta=f"{passed/total*100:.0f}%")
        with col3:
            st.metric(
                t["dq_fail"], failed, delta=f"-{failed/total*100:.0f}%", delta_color="inverse"
            )

        st.dataframe(dq_df, width="stretch")
    else:
        st.info(t["dq_empty"])

except Exception as e:
    st.warning(f"{t['dq_error']}: {e}")

# ─── Footer ──────────────────────────────────────────────────────────────────
st.markdown("---")
st.markdown(t["footer"])
