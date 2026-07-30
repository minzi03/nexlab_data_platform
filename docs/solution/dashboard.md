# Dashboard Streamlit — Chi Tiết

## 1. Tổng quan

Dashboard trực quan hóa dữ liệu taxi NYC qua 3 câu hỏi kinh doanh chính, hỗ trợ tiếng Anh và tiếng Việt.

**URL:** http://localhost:8501

## 2. Kiến trúc Dashboard

```
┌─────────────────────────────────────────────────────────────┐
│                    STREAMLIT DASHBOARD                       │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Sidebar                                              │  │
│  │  ├── Language selector (EN/VI)                        │  │
│  │  └── Date picker (Business Date)                     │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  KPI Cards                                            │  │
│  │  ├── Total Trips                                      │  │
│  │  ├── Total Revenue                                    │  │
│  │  ├── Avg Fare                                         │  │
│  │  └── Avg Tip                                          │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Q1: Daily Revenue Trends                             │  │
│  │  ├── Bar chart: Total Trips                           │  │
│  │  └── Line chart: Total Revenue                        │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Q2: Zone Revenue Performance                         │  │
│  │  ├── Bar chart: Top 10 zones                          │  │
│  │  └── Scatter: Pickups vs Revenue                      │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Q3: Hourly Demand Patterns                           │  │
│  │  ├── Bar chart: Trips by hour                         │  │
│  │  └── Line chart: Avg fare by hour                     │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Data Quality Status                                  │  │
│  │  ├── Metrics: Total/Passed/Failed                     │  │
│  │  └── Table: DQ check details                          │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

## 3. Kết nối Data Source

### 3.1 Trino Connection

```python
from trino.dbapi import connect as trino_connect

@st.cache_resource
def get_trino_connection():
    return trino_connect(
        host="trino",      # Docker service name
        port=8080,
        user="nexlab",
        catalog="lakehouse",
        schema="gold",
    )
```

**Sử dụng cho:** KPI metrics, Q1/Q2/Q3 charts

### 3.2 PostgreSQL Connection

```python
import psycopg2

@st.cache_resource
def get_pg_connection():
    return psycopg2.connect(
        host="postgres",    # Docker service name
        port=5432,
        user="nexlab",
        password="nexlab_secret_2026",
        dbname="nexlab_airflow",
    )
```

**Sử dụng cho:** DQ check results

## 4. Chi tiết từng Section

### 4.1 KPI Cards

```sql
SELECT
    SUM(total_trips) as total_trips,
    SUM(total_revenue) as total_revenue,
    AVG(avg_fare) as avg_fare,
    AVG(avg_tip) as avg_tip
FROM lakehouse.gold.mart_daily_revenue
WHERE cob_dt = DATE '{cob_dt_str}'
```

**Hiển thị:**
- Tổng chuyến đi: `74,524,087`
- Tổng doanh thu: `$1,880,695,082`
- Giá vé trung bình: `$17.59`
- Tiền boa trung bình: `$3.12`

### 4.2 Q1: Daily Revenue Trends

```sql
SELECT
    trip_date,
    total_trips,
    total_revenue,
    avg_fare,
    avg_tip
FROM lakehouse.gold.mart_daily_revenue
WHERE cob_dt = DATE '{cob_dt_str}'
ORDER BY trip_date
```

**Biểu đồ:**
- **Bar chart**: Tổng chuyến đi (trục trái)
- **Line chart**: Tổng doanh thu (trục phải)
- **Dual-axis**: Hiển thị mối tương quan giữa trips và revenue

### 4.3 Q2: Zone Revenue Performance

```sql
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
```

**Biểu đồ:**
- **Bar chart**: Top 10 khu vực theo doanh thu
- **Scatter plot**: Lượt đón vs Doanh thu (bubble size = avg fare)

### 4.4 Q3: Hourly Demand Patterns

```sql
SELECT
    hour_of_day,
    total_trips,
    avg_fare,
    avg_passengers
FROM lakehouse.gold.mart_hourly_patterns
WHERE cob_dt = DATE '{cob_dt_str}'
ORDER BY hour_of_day
```

**Biểu đồ:**
- **Bar chart**: Số chuyến đi theo giờ
- **Line chart**: Giá vé trung bình theo giờ
- **Info box**: Giờ cao điểm (peak hour)

### 4.5 Data Quality Status

```sql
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
```

**Hiển thị:**
- **Metrics**: Tổng kiểm tra, Đạt, Không đạt
- **Table**: Chi tiết từng check

## 5. Song ngữ (EN/VI)

### 5.1 Implementation

```python
T = {
    "vi": {
        "page_title": "Phân tích chuyến đi NYC TLC",
        "kpi_trips": "Tổng chuyến đi",
        "kpi_revenue": "Tổng doanh thu",
        # ... 60+ keys
    },
    "en": {
        "page_title": "NYC TLC Trip Analytics",
        "kpi_trips": "Total Trips",
        "kpi_revenue": "Total Revenue",
        # ... 60+ keys
    },
}

# Language selector
lang = st.sidebar.radio("🌐 Language / Ngôn ngữ", ["English", "Vietnamese"])
t = T["en" if lang == "English" else "vi"]

# Sử dụng
st.title(t["main_title"])
st.metric(t["kpi_trips"], f"{kpi_df['total_trips'].iloc[0]:,.0f}")
```

### 5.2 Translation Keys

| Key | Vietnamese | English |
|---|---|---|
| `main_title` | Bảng điều khiển phân tích chuyến đi NYC TLC | NYC TLC Trip Data Analytics Dashboard |
| `kpi_trips` | Tổng chuyến đi | Total Trips |
| `kpi_revenue` | Tổng doanh thu | Total Revenue |
| `kpi_fare` | Giá vé trung bình | Avg Fare |
| `kpi_tip` | Tiền boa trung bình | Avg Tip |
| `q1_title` | Câu hỏi 1: Xu hướng doanh thu hàng ngày | Question 1: Daily Revenue Trends |
| `q2_title` | Câu hỏi 2: Doanh thu theo khu vực | Question 2: Zone Revenue Performance |
| `q3_title` | Câu hỏi 3: Nhu cầu theo giờ trong ngày | Question 3: Hourly Demand Patterns |
| `dq_title` | Trạng thái chất lượng dữ liệu | Data Quality Status |
| `peak_hour` | Giờ cao điểm | Peak Hour |

## 6. Performance

### 6.1 Caching

```python
@st.cache_resource
def get_trino_connection():
    # Connection cached across reruns
    return trino_connect(...)

@st.cache_resource
def get_pg_connection():
    # Connection cached across reruns
    return psycopg2.connect(...)
```

**Lợi ích:**
- Connection reuse (không tạo kết nối mới mỗi rerun)
- Giảm latency cho các query tiếp theo

### 6.2 Query Optimization

- **Partition pruning**: Query chỉ scan partition `cob_dt` cần thiết
- **Trino OLAP**: Query tối ưu cho aggregation queries
- **Limit results**: `LIMIT 20` để tránh load quá nhiều data

## 7. Responsive Design

```python
st.set_page_config(
    page_title="NYC TLC Trip Analytics",
    page_icon="🚕",
    layout="wide",  # Full width layout
)
```

**Tính năng:**
- `layout="wide"`: Sử dụng toàn bộ chiều rộng màn hình
- `st.columns(4)`: KPI cards responsive
- `st.columns(2)`: Charts responsive
- `width="stretch"`: Charts tự động co giãn

## 8. Extending Dashboard

### 8.1 Thêm câu hỏi mới

```python
# Thêm translation key
T["vi"]["q4_title"] = "Câu hỏi 4: Phân tích theo borough"
T["en"]["q4_title"] = "Question 4: Borough Analysis"

# Thêm section
st.header(t["q4_title"])
q4_sql = """
SELECT borough, SUM(total_revenue) as revenue
FROM lakehouse.gold.mart_zone_stats s
JOIN lakehouse.silver.dim_zones z ON s.zone_id = z.zone_id
GROUP BY borough
"""
q4_df = query_trino(q4_sql)
fig = px.bar(q4_df, x="borough", y="revenue")
st.plotly_chart(fig, width="stretch")
```

### 8.2 Thêm metric mới

```python
# Thêm vào KPI section
col5 = st.columns(5)  # Thêm column thứ 5
with col5[4]:
    st.metric("Unique Zones", f"{kpi_df['unique_zones'].iloc[0]:,}")
```

### 8.3 Thêm filter mới

```python
# Thêm filter trong sidebar
borough = st.sidebar.selectbox("Borough", ["All", "Manhattan", "Brooklyn", ...])
if borough != "All":
    sql += f" AND z.borough = '{borough}'"
```
