# -*- coding: utf-8 -*-
"""
Generate all architecture diagrams for the Nexlab Data Platform project.

Produces 7 PNG diagrams:
1. system_architecture.png  — 6-layer full stack
2. medallion_layers.png     — Bronze/Silver/Gold detail
3. data_flow.png            — End-to-end data movement
4. dag_pipeline.png         — Airflow DAG task graph
5. star_schema.png          — Fact/Dim table relationships
6. docker_services.png      — Docker Compose service map
7. dashboard_mockup.png     — Streamlit dashboard layout
"""

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
import numpy as np
import os

# ── Color Palette ──────────────────────────────────────────────
C = {
    "bg":        "#0F172A",
    "card":      "#1E293B",
    "border":    "#334155",
    "text":      "#F8FAFC",
    "text_dim":  "#94A3B8",
    "accent":    "#38BDF8",
    "green":     "#4ADE80",
    "yellow":    "#FACC15",
    "orange":    "#FB923C",
    "red":       "#F87171",
    "purple":    "#C084FC",
    "pink":      "#F472B6",
    "teal":      "#2DD4BF",
    "blue":      "#60A5FA",
    "indigo":    "#818CF8",
    "bronze":    "#CD7F32",
    "silver":    "#C0C0C0",
    "gold":      "#FFD700",
    "spark":     "#E25A1C",
    "iceberg":   "#4FC3F7",
    "minio":     "#C72C48",
    "trino":     "#5890FF",
    "airflow":   "#017CEE",
    "postgres":  "#336791",
    "streamlit": "#FF4B4B",
}

OUT = "docs/images"
os.makedirs(OUT, exist_ok=True)


def save(fig, name):
    fig.savefig(f"{OUT}/{name}", dpi=200, bbox_inches="tight",
                facecolor=fig.get_facecolor(), edgecolor="none")
    plt.close(fig)
    print(f"  OK: {name}")


# ═══════════════════════════════════════════════════════════════
# 1. SYSTEM ARCHITECTURE — 6-Layer Stack
# ═══════════════════════════════════════════════════════════════
def draw_system_architecture():
    fig, ax = plt.subplots(figsize=(16, 11))
    fig.set_facecolor(C["bg"])
    ax.set_facecolor(C["bg"])
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 11)
    ax.axis("off")

    # Title
    ax.text(8, 10.6, "NYC TLC Data Lakehouse — System Architecture",
            ha="center", va="center", fontsize=18, fontweight="bold",
            color=C["text"], fontfamily="monospace")
    ax.text(8, 10.2, "Nexlab Data Engineer Entrance Test  |  Medallion Architecture",
            ha="center", va="center", fontsize=10, color=C["text_dim"])

    layers = [
        (9.5,  "SERVING LAYER",       C["streamlit"], [
            ("Streamlit\nDashboard", C["streamlit"]),
            ("Plotly\nCharts", C["accent"]),
            ("EN / VI\nBilingual", C["teal"]),
        ]),
        (8.0, "ORCHESTRATION LAYER",  C["airflow"], [
            ("Airflow\nWebserver\n:8080", C["airflow"]),
            ("Airflow\nScheduler", C["airflow"]),
            ("SparkSubmit\nOperator", C["spark"]),
        ]),
        (6.5, "PROCESSING LAYER",      C["spark"], [
            ("Spark Master\n:7077", C["spark"]),
            ("Spark Worker\n1 Core / 1GB", C["spark"]),
            ("PySpark\n3.5 Jobs", C["orange"]),
        ]),
        (5.0, "QUERY ENGINE LAYER",    C["trino"], [
            ("Trino 435\n:8088", C["trino"]),
            ("Iceberg\nConnector", C["iceberg"]),
            ("OLAP\nQueries", C["blue"]),
        ]),
        (3.5, "LAKEHOUSE LAYER",       C["iceberg"], [
            ("Iceberg REST\nCatalog :8181", C["iceberg"]),
            ("MinIO S3\n:9000 / :9001", C["minio"]),
            ("7 Iceberg\nTables", C["yellow"]),
        ]),
        (2.0, "METADATA LAYER",        C["postgres"], [
            ("PostgreSQL 15\n:5432", C["postgres"]),
            ("ops schema\n(3 tables)", C["indigo"]),
            ("DQ Results\n+ ETL Flags", C["purple"]),
        ]),
    ]

    for y, label, color, boxes in layers:
        # Layer background
        rect = FancyBboxPatch((0.5, y - 0.55), 15, 1.15,
                              boxstyle="round,pad=0.05",
                              facecolor=color + "15", edgecolor=color,
                              linewidth=1.5, alpha=0.85)
        ax.add_patch(rect)
        # Layer label
        ax.text(0.9, y + 0.35, label, ha="left", va="center",
                fontsize=11, fontweight="bold", color=color)

        # Boxes
        n = len(boxes)
        bw = 3.8
        gap = 0.5
        total = n * bw + (n - 1) * gap
        start_x = (16 - total) / 2
        for i, (txt, bc) in enumerate(boxes):
            bx = start_x + i * (bw + gap)
            box = FancyBboxPatch((bx, y - 0.45), bw, 0.75,
                                 boxstyle="round,pad=0.08",
                                 facecolor=C["card"], edgecolor=bc,
                                 linewidth=1.2)
            ax.add_patch(box)
            ax.text(bx + bw / 2, y - 0.075, txt, ha="center", va="center",
                    fontsize=8.5, color=C["text"], fontfamily="monospace")

    # Arrows between layers
    for i in range(len(layers) - 1):
        y1 = layers[i][0] - 0.55
        y2 = layers[i + 1][0] + 0.6
        ax.annotate("", xy=(8, y2), xytext=(8, y1),
                    arrowprops=dict(arrowstyle="->", color=C["text_dim"],
                                    lw=1.2, connectionstyle="arc3,rad=0"))

    # Data source badge
    src_box = FancyBboxPatch((0.3, 1.1), 3.5, 0.7,
                             boxstyle="round,pad=0.08",
                             facecolor=C["yellow"] + "20", edgecolor=C["yellow"],
                             linewidth=1.5)
    ax.add_patch(src_box)
    ax.text(2.05, 1.45, "[SRC] NYC TLC Parquet\n       2022 + 2023 (24 files, ~10GB)",
            ha="center", va="center", fontsize=8, color=C["yellow"])

    # Network badge
    net_box = FancyBboxPatch((12.2, 1.1), 3.5, 0.7,
                             boxstyle="round,pad=0.08",
                             facecolor=C["teal"] + "20", edgecolor=C["teal"],
                             linewidth=1.5)
    ax.add_patch(net_box)
    ax.text(13.95, 1.45, "[NET] Docker Network\n       nexlab_net (bridge)",
            ha="center", va="center", fontsize=8, color=C["teal"])

    save(fig, "system_architecture.png")


# ═══════════════════════════════════════════════════════════════
# 2. MEDALLION LAYERS — Bronze/Silver/Gold Detail
# ═══════════════════════════════════════════════════════════════
def draw_medallion():
    fig, ax = plt.subplots(figsize=(16, 9))
    fig.set_facecolor(C["bg"])
    ax.set_facecolor(C["bg"])
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 9)
    ax.axis("off")

    ax.text(8, 8.6, "Medallion Architecture — Data Layers",
            ha="center", va="center", fontsize=18, fontweight="bold",
            color=C["text"], fontfamily="monospace")

    layers = [
        (1.0, 13.0, "BRONZE", C["bronze"], "Raw Ingestion",
         ["yellow_trips\n~78M rows", "taxi_zones\n265 rows"],
         ["Append mode", "Parquet → Iceberg", "Add metadata cols"]),
        (4.0, 13.0, "SILVER", C["silver"], "Cleansed & Typed",
         ["fact_trips\n~74M rows", "dim_zones\n265 rows"],
         ["SHA-256 key", "DQ filters", "SCD Type 1"]),
        (7.0, 13.0, "GOLD", C["gold"], "Business Marts",
         ["mart_daily_revenue\n747 rows", "mart_zone_stats\n6,328 rows", "mart_hourly_patterns\n168 rows"],
         ["Aggregations", "overwritePartitions", "Dashboard-ready"]),
    ]

    for y, xend, name, color, subtitle, tables, features in layers:
        # Main layer box
        rect = FancyBboxPatch((1.0, y), 14, 2.3,
                              boxstyle="round,pad=0.1",
                              facecolor=color + "12", edgecolor=color,
                              linewidth=2)
        ax.add_patch(rect)
        # Layer name badge
        badge = FancyBboxPatch((1.3, y + 1.55), 2.5, 0.55,
                               boxstyle="round,pad=0.08",
                               facecolor=color, edgecolor="none")
        ax.add_patch(badge)
        ax.text(2.55, y + 1.825, f"  {name}", ha="center", va="center",
                fontsize=13, fontweight="bold", color="#0F172A")
        ax.text(5.5, y + 1.825, subtitle, ha="left", va="center",
                fontsize=10, color=C["text_dim"])

        # Tables
        tw = 2.8
        tg = 0.3
        total_tw = len(tables) * tw + (len(tables) - 1) * tg
        tx_start = 4.5
        for i, tbl in enumerate(tables):
            tx = tx_start + i * (tw + tg)
            tbox = FancyBboxPatch((tx, y + 0.3), tw, 1.0,
                                  boxstyle="round,pad=0.08",
                                  facecolor=C["card"], edgecolor=color,
                                  linewidth=1)
            ax.add_patch(tbox)
            ax.text(tx + tw / 2, y + 0.8, tbl, ha="center", va="center",
                    fontsize=8.5, color=C["text"], fontfamily="monospace")

        # Features
        fx = 12.0
        for j, feat in enumerate(features):
            fy = y + 1.6 - j * 0.45
            ax.text(fx, fy, f"• {feat}", ha="left", va="center",
                    fontsize=8, color=color)

    # Arrows
    for i in range(2):
        y1 = layers[i][0] + 2.3
        y2 = layers[i + 1][0]
        ax.annotate("", xy=(8, y2 + 0.05), xytext=(8, y1 - 0.05),
                    arrowprops=dict(arrowstyle="-|>", color=C["text"],
                                    lw=2, mutation_scale=15))
        mid_y = (y1 + y2) / 2
        label = "Spark Transform\noverwritePartitions" if i == 0 else "Spark Aggregate\noverwritePartitions"
        ax.text(8.3, mid_y, label, ha="left", va="center",
                fontsize=7.5, color=C["accent"], fontfamily="monospace")

    # Idempotency note
    ax.text(8, 0.3, "Idempotency: Bronze=Append  |  Silver=overwritePartitions  |  Gold=overwritePartitions",
            ha="center", va="center", fontsize=9, color=C["text_dim"],
            fontstyle="italic")

    save(fig, "medallion_layers.png")


# ═══════════════════════════════════════════════════════════════
# 3. DATA FLOW — End-to-End Pipeline
# ═══════════════════════════════════════════════════════════════
def draw_data_flow():
    fig, ax = plt.subplots(figsize=(16, 8))
    fig.set_facecolor(C["bg"])
    ax.set_facecolor(C["bg"])
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 8)
    ax.axis("off")

    ax.text(8, 7.6, "End-to-End Data Flow",
            ha="center", va="center", fontsize=18, fontweight="bold",
            color=C["text"], fontfamily="monospace")

    steps = [
        (1.0, 4.0, "[01]", "NYC TLC\nParquet Files", C["yellow"], "2022+2023\n24 files ~10GB"),
        (3.5, 4.0, "[02]", "MinIO\nS3 Storage", C["minio"], "nexlab-lakehouse\nbucket"),
        (6.0, 4.0, "[03]", "Bronze Layer", C["bronze"], "yellow_trips\ntaxi_zones"),
        (8.5, 4.0, "[04]", "Spark 3.5\nTransform", C["spark"], "Clean + Filter\nSHA-256 Key"),
        (11.0, 4.0, "[05]", "Silver Layer", C["silver"], "fact_trips\ndim_zones"),
        (13.5, 4.0, "[06]", "Gold Layer", C["gold"], "3 Mart Tables"),
    ]

    for x, y, icon, label, color, detail in steps:
        # Main box
        box = FancyBboxPatch((x - 0.9, y - 0.9), 2.2, 1.8,
                             boxstyle="round,pad=0.1",
                             facecolor=C["card"], edgecolor=color,
                             linewidth=1.5)
        ax.add_patch(box)
        ax.text(x + 0.2, y + 0.45, icon, ha="center", va="center", fontsize=12, color=color)
        ax.text(x + 0.2, y - 0.1, label, ha="center", va="center",
                fontsize=8, color=C["text"], fontweight="bold",
                fontfamily="monospace")
        ax.text(x + 0.2, y - 0.55, detail, ha="center", va="center",
                fontsize=6.5, color=C["text_dim"])

    # Arrows between main steps
    for i in range(len(steps) - 1):
        x1 = steps[i][0] + 1.3
        x2 = steps[i + 1][0] - 0.9
        ax.annotate("", xy=(x2, 4.0), xytext=(x1, 4.0),
                    arrowprops=dict(arrowstyle="-|>", color=C["accent"],
                                    lw=1.5, mutation_scale=12))

    # Bottom row: Query + Serve
    bottom_steps = [
        (5.0, 1.5, "[Q]", "Trino 435\nOLAP Query", C["trino"], "Iceberg REST\nConnector"),
        (8.5, 1.5, "[D]", "Streamlit\nDashboard", C["streamlit"], "Plotly Charts\nEN / VI"),
        (12.0, 1.5, "[DB]", "PostgreSQL\nDQ Results", C["postgres"], "18 DQ Checks\nETL Flags"),
    ]

    for x, y, icon, label, color, detail in bottom_steps:
        box = FancyBboxPatch((x - 0.9, y - 0.7), 2.2, 1.5,
                             boxstyle="round,pad=0.1",
                             facecolor=C["card"], edgecolor=color,
                             linewidth=1.2)
        ax.add_patch(box)
        ax.text(x + 0.2, y + 0.3, icon, ha="center", va="center", fontsize=12, color=color)
        ax.text(x + 0.2, y - 0.1, label, ha="center", va="center",
                fontsize=7.5, color=C["text"], fontweight="bold",
                fontfamily="monospace")
        ax.text(x + 0.2, y - 0.4, detail, ha="center", va="center",
                fontsize=6, color=C["text_dim"])

    # Gold → Trino arrow
    ax.annotate("", xy=(5.0, 2.2), xytext=(13.5, 3.1),
                arrowprops=dict(arrowstyle="-|>", color=C["gold"],
                                lw=1.2, connectionstyle="arc3,rad=-0.3",
                                mutation_scale=12))
    ax.text(9.0, 2.9, "Trino reads\nIceberg tables", ha="center", va="center",
            fontsize=7, color=C["gold"], fontfamily="monospace")

    # Trino → Dashboard arrow
    ax.annotate("", xy=(8.5, 2.2), xytext=(6.1, 1.5),
                arrowprops=dict(arrowstyle="-|>", color=C["accent"],
                                lw=1.2, mutation_scale=12))

    # Trino → PostgreSQL arrow
    ax.annotate("", xy=(12.0, 2.2), xytext=(10.6, 1.5),
                arrowprops=dict(arrowstyle="-|>", color=C["accent"],
                                lw=1.2, mutation_scale=12))

    # Airflow badge
    af_box = FancyBboxPatch((0.5, 0.3), 3.5, 0.7,
                            boxstyle="round,pad=0.08",
                            facecolor=C["airflow"] + "20", edgecolor=C["airflow"],
                            linewidth=1.2)
    ax.add_patch(af_box)
    ax.text(2.25, 0.65, ">> Airflow 2.10 -- Orchestrates all Spark jobs",
            ha="center", va="center", fontsize=7.5, color=C["airflow"])

    save(fig, "data_flow.png")


# ═══════════════════════════════════════════════════════════════
# 4. DAG PIPELINE — Airflow Task Graph
# ═══════════════════════════════════════════════════════════════
def draw_dag_pipeline():
    fig, ax = plt.subplots(figsize=(14, 7))
    fig.set_facecolor(C["bg"])
    ax.set_facecolor(C["bg"])
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 7)
    ax.axis("off")

    ax.text(7, 6.6, "Airflow DAG — nyctlc_pipeline_dag",
            ha="center", va="center", fontsize=16, fontweight="bold",
            color=C["text"], fontfamily="monospace")
    ax.text(7, 6.2, "Manual Trigger  |  Retry: 2x, 5min delay  |  Tags: nyctlc, medallion",
            ha="center", va="center", fontsize=8, color=C["text_dim"])

    # Group backgrounds
    groups = [
        (0.3, 3.8, 2.6, "BRONZE", C["bronze"]),
        (3.5, 3.8, 2.8, "SILVER", C["silver"]),
        (6.8, 3.8, 3.6, "GOLD", C["gold"]),
        (10.8, 3.8, 2.6, "DQ", C["red"]),
    ]
    for x, y, w, label, color in groups:
        rect = FancyBboxPatch((x, y - 2.8), w, 5.2,
                              boxstyle="round,pad=0.1",
                              facecolor=color + "08", edgecolor=color,
                              linewidth=1, linestyle="--")
        ax.add_patch(rect)
        ax.text(x + w / 2, y + 2.2, label, ha="center", va="center",
                fontsize=10, fontweight="bold", color=color, alpha=0.6)

    # Task boxes
    tasks = {
        "ingest":       (1.6,  4.0, "ingest_trips", C["bronze"]),
        "zones":        (4.5,  4.8, "transform_zones", C["silver"]),
        "trips":        (4.5,  3.2, "transform_trips", C["silver"]),
        "revenue":      (7.5, 5.2, "daily_revenue", C["gold"]),
        "zone_stats":   (7.5, 4.0, "zone_stats", C["gold"]),
        "hourly":       (7.5, 2.8, "hourly_patterns", C["gold"]),
        "dq":           (12.0, 4.0, "dq_check", C["red"]),
    }

    for key, (x, y, label, color) in tasks.items():
        w = 2.4
        h = 0.7
        box = FancyBboxPatch((x - w / 2, y - h / 2), w, h,
                             boxstyle="round,pad=0.08",
                             facecolor=C["card"], edgecolor=color,
                             linewidth=1.5)
        ax.add_patch(box)
        ax.text(x, y, label, ha="center", va="center",
                fontsize=8, color=C["text"], fontfamily="monospace")

    # Dependencies (arrows)
    arrow_kw = dict(arrowstyle="-|>", color=C["text_dim"], lw=1.2, mutation_scale=10)
    deps = [
        ("ingest", "zones"),
        ("ingest", "trips"),
        ("zones", "trips"),
        ("trips", "revenue"),
        ("trips", "zone_stats"),
        ("trips", "hourly"),
        ("revenue", "dq"),
        ("zone_stats", "dq"),
        ("hourly", "dq"),
    ]
    for src, dst in deps:
        sx, sy, _, _ = tasks[src]
        dx, dy, _, _ = tasks[dst]
        ax.annotate("", xy=(dx - 1.2, dy), xytext=(sx + 1.2, sy),
                    arrowprops=arrow_kw)

    # Legend
    ax.text(7, 0.6, "Retry: 2× with 5-min delay  |  DAG: manual trigger (schedule_interval=None)  |  max_active_tasks=4",
            ha="center", va="center", fontsize=7.5, color=C["text_dim"])

    save(fig, "dag_pipeline.png")


# ═══════════════════════════════════════════════════════════════
# 5. STAR SCHEMA — Fact/Dim Relationships
# ═══════════════════════════════════════════════════════════════
def draw_star_schema():
    fig, ax = plt.subplots(figsize=(14, 8))
    fig.set_facecolor(C["bg"])
    ax.set_facecolor(C["bg"])
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 8)
    ax.axis("off")

    ax.text(7, 7.6, "Star Schema — Silver Layer Data Model",
            ha="center", va="center", fontsize=16, fontweight="bold",
            color=C["text"], fontfamily="monospace")

    # Fact table (center)
    fx, fy = 7.0, 4.0
    fw, fh = 4.5, 3.2
    fact_rect = FancyBboxPatch((fx - fw / 2, fy - fh / 2), fw, fh,
                               boxstyle="round,pad=0.1",
                               facecolor=C["silver"] + "15", edgecolor=C["silver"],
                               linewidth=2)
    ax.add_patch(fact_rect)
    ax.text(fx, fy + 1.3, "* silver.fact_trips", ha="center", va="center",
            fontsize=12, fontweight="bold", color=C["silver"])
    fact_cols = [
        "trip_id (PK, SHA-256)",
        "vendor_id",
        "pickup_datetime",
        "dropoff_datetime",
        "pickup_zone_id (FK)  ──→",
        "dropoff_zone_id (FK)  ──→",
        "trip_distance_miles",
        "fare_amount",
        "tip_amount",
        "total_amount",
        "trip_duration_min",
        "cob_dt (partition)",
    ]
    for i, col in enumerate(fact_cols):
        color = C["accent"] if "FK" in col else C["text"]
        ax.text(fx - fw / 2 + 0.3, fy + 0.9 - i * 0.22, col,
                ha="left", va="center", fontsize=7, color=color,
                fontfamily="monospace")

    # Dim table (left)
    dx, dy = 1.8, 5.0
    dw, dh = 3.0, 2.5
    dim_rect = FancyBboxPatch((dx - dw / 2, dy - dh / 2), dw, dh,
                              boxstyle="round,pad=0.1",
                              facecolor=C["teal"] + "15", edgecolor=C["teal"],
                              linewidth=1.5)
    ax.add_patch(dim_rect)
    ax.text(dx, dy + 0.9, "[DIM] silver.dim_zones", ha="center", va="center",
            fontsize=10, fontweight="bold", color=C["teal"])
    dim_cols = [
        "zone_id (PK)",
        "zone_name",
        "borough",
        "effective_from",
        "effective_to",
        "is_current",
    ]
    for i, col in enumerate(dim_cols):
        ax.text(dx - dw / 2 + 0.2, dy + 0.5 - i * 0.28, col,
                ha="left", va="center", fontsize=7.5, color=C["text"],
                fontfamily="monospace")

    # Dim table (right)
    dx2, dy2 = 12.2, 5.0
    dim_rect2 = FancyBboxPatch((dx2 - dw / 2, dy2 - dh / 2), dw, dh,
                               boxstyle="round,pad=0.1",
                               facecolor=C["teal"] + "15", edgecolor=C["teal"],
                               linewidth=1.5)
    ax.add_patch(dim_rect2)
    ax.text(dx2, dy2 + 0.9, "🏷️ silver.dim_zones", ha="center", va="center",
            fontsize=10, fontweight="bold", color=C["teal"])
    for i, col in enumerate(dim_cols):
        ax.text(dx2 - dw / 2 + 0.2, dy2 + 0.5 - i * 0.28, col,
                ha="left", va="center", fontsize=7.5, color=C["text"],
                fontfamily="monospace")

    # FK arrows
    ax.annotate("pickup_zone_id", xy=(dx + dw / 2, dy),
                xytext=(fx - fw / 2, fy + 0.1),
                arrowprops=dict(arrowstyle="<->", color=C["accent"],
                                lw=1.5, connectionstyle="arc3,rad=0.15"))
    ax.annotate("dropoff_zone_id", xy=(dx2 - dw / 2, dy2),
                xytext=(fx + fw / 2, fy + 0.1),
                arrowprops=dict(arrowstyle="<->", color=C["accent"],
                                lw=1.5, connectionstyle="arc3,rad=-0.15"))

    # Gold marts (bottom)
    gold_tables = [
        (3.5, 1.2, "mart_daily_revenue\n747 rows", C["gold"]),
        (7.0, 1.2, "mart_zone_stats\n6,328 rows", C["gold"]),
        (10.5, 1.2, "mart_hourly_patterns\n168 rows", C["gold"]),
    ]
    for gx, gy, gtxt, gcol in gold_tables:
        gbox = FancyBboxPatch((gx - 1.6, gy - 0.5), 3.2, 1.0,
                              boxstyle="round,pad=0.08",
                              facecolor=gcol + "15", edgecolor=gcol,
                              linewidth=1.2)
        ax.add_patch(gbox)
        ax.text(gx, gy, gtxt, ha="center", va="center",
                fontsize=8, color=gcol, fontfamily="monospace")

    # Fact → Gold arrows
    for gx, gy, _, _ in gold_tables:
        ax.annotate("", xy=(gx, gy + 0.5), xytext=(fx, fy - fh / 2),
                    arrowprops=dict(arrowstyle="-|>", color=C["gold"],
                                    lw=1, connectionstyle="arc3,rad=0",
                                    mutation_scale=10))

    ax.text(7, 0.3, "SCD Type 1: dim_zones full refresh  |  fact_trips: ~74M rows (after DQ filter from ~78M Bronze)",
            ha="center", va="center", fontsize=7.5, color=C["text_dim"])

    save(fig, "star_schema.png")


# ═══════════════════════════════════════════════════════════════
# 6. DOCKER SERVICES — Service Map
# ═══════════════════════════════════════════════════════════════
def draw_docker_services():
    fig, ax = plt.subplots(figsize=(16, 9))
    fig.set_facecolor(C["bg"])
    ax.set_facecolor(C["bg"])
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 9)
    ax.axis("off")

    ax.text(8, 8.6, "Docker Compose — 11 Services (~7GB Total)",
            ha="center", va="center", fontsize=16, fontweight="bold",
            color=C["text"], fontfamily="monospace")

    services = [
        # Row 1 — Data
        (2.0, 6.5, "postgres", "PostgreSQL 15", ":5432", "400MB", C["postgres"]),
        (5.0, 6.5, "minio", "MinIO S3", ":9000/:9001", "384MB", C["minio"]),
        (8.0, 6.5, "mc", "MinIO Client", "init → exit", "n/a", C["minio"]),
        (11.0, 6.5, "iceberg-rest", "Iceberg REST", ":8181", "384MB", C["iceberg"]),
        (14.0, 6.5, "trino", "Trino 435", ":8088", "1200MB", C["trino"]),
        # Row 2 — Compute
        (2.0, 4.0, "spark-master", "Spark Master", ":7077/:8081", "1200MB", C["spark"]),
        (5.0, 4.0, "spark-worker-1", "Spark Worker", ":8089", "1600MB", C["spark"]),
        # Row 3 — Orchestration
        (9.0, 4.0, "airflow-webserver", "Airflow Web", ":8080", "800MB", C["airflow"]),
        (12.5, 4.0, "airflow-scheduler", "Airflow Sched", "-", "1300MB", C["airflow"]),
        # Row 4 — Init + Serving
        (2.0, 1.5, "airflow-init", "Airflow Init", "init → exit", "n/a", C["airflow"]),
        (6.0, 1.5, "streamlit", "Streamlit", ":8501", "512MB", C["streamlit"]),
    ]

    for x, y, name, label, port, mem, color in services:
        w = 2.6
        h = 1.8
        box = FancyBboxPatch((x - w / 2, y - h / 2), w, h,
                             boxstyle="round,pad=0.1",
                             facecolor=C["card"], edgecolor=color,
                             linewidth=1.5)
        ax.add_patch(box)
        ax.text(x, y + 0.5, name, ha="center", va="center",
                fontsize=8, fontweight="bold", color=color,
                fontfamily="monospace")
        ax.text(x, y + 0.15, label, ha="center", va="center",
                fontsize=7.5, color=C["text"])
        ax.text(x, y - 0.15, f"[PORT] {port}", ha="center", va="center",
                fontsize=6.5, color=C["text_dim"])
        ax.text(x, y - 0.45, f"[MEM] {mem}", ha="center", va="center",
                fontsize=6.5, color=C["text_dim"])

    # Network badge
    net = FancyBboxPatch((10.5, 0.8), 5.0, 0.8,
                         boxstyle="round,pad=0.08",
                         facecolor=C["teal"] + "15", edgecolor=C["teal"],
                         linewidth=1)
    ax.add_patch(net)
    ax.text(13.0, 1.2, "[NET] Network: nexlab_net (bridge)\n      Volumes: postgres-data, minio-data, airflow-logs",
            ha="center", va="center", fontsize=7, color=C["teal"])

    save(fig, "docker_services.png")


# ═══════════════════════════════════════════════════════════════
# 7. DASHBOARD MOCKUP — Streamlit Layout
# ═══════════════════════════════════════════════════════════════
def draw_dashboard_mockup():
    fig, ax = plt.subplots(figsize=(14, 9))
    fig.set_facecolor(C["bg"])
    ax.set_facecolor(C["bg"])
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 9)
    ax.axis("off")

    ax.text(7, 8.6, "Streamlit Dashboard — NYC TLC Trip Analytics",
            ha="center", va="center", fontsize=16, fontweight="bold",
            color=C["text"], fontfamily="monospace")

    # Sidebar
    sidebar = FancyBboxPatch((0.2, 1.0), 2.5, 7.2,
                             boxstyle="round,pad=0.1",
                             facecolor=C["card"], edgecolor=C["border"],
                             linewidth=1)
    ax.add_patch(sidebar)
    ax.text(1.45, 7.8, ">> Settings", ha="center", va="center",
            fontsize=9, fontweight="bold", color=C["accent"])
    ax.text(1.45, 7.2, "[LANG] Language\n       O English\n       * Vietnamese", ha="left", va="center",
            fontsize=7.5, color=C["text"])
    ax.text(1.45, 6.2, "[DATE] Business Date\n       [2023-12-31]", ha="left", va="center",
            fontsize=7.5, color=C["text"])
    ax.text(1.45, 5.2, "[SRC] Data Source\n       Trino -> Iceberg", ha="left", va="center",
            fontsize=7.5, color=C["text_dim"])
    ax.text(1.45, 4.2, "[FILT] Filters\n       Date Range: 2022-2023", ha="left", va="center",
            fontsize=7.5, color=C["text_dim"])

    # Main content area
    # KPI Cards
    kpis = [
        (3.5, 7.5, "Total Trips", "74.2M", C["accent"]),
        (6.0, 7.5, "Total Revenue", "$1.82B", C["green"]),
        (8.5, 7.5, "Avg Fare", "$18.50", C["yellow"]),
        (11.0, 7.5, "Avg Tip", "$3.20", C["purple"]),
    ]
    for x, y, label, value, color in kpis:
        kpi_box = FancyBboxPatch((x - 1.1, y - 0.55), 2.4, 1.1,
                                 boxstyle="round,pad=0.08",
                                 facecolor=C["card"], edgecolor=color,
                                 linewidth=1.2)
        ax.add_patch(kpi_box)
        ax.text(x + 0.1, y + 0.15, value, ha="center", va="center",
                fontsize=14, fontweight="bold", color=color)
        ax.text(x + 0.1, y - 0.2, label, ha="center", va="center",
                fontsize=7.5, color=C["text_dim"])

    # Q1 — Daily Revenue (bar + line)
    q1 = FancyBboxPatch((3.2, 4.5), 5.0, 2.3,
                        boxstyle="round,pad=0.1",
                        facecolor=C["card"], edgecolor=C["accent"],
                        linewidth=1)
    ax.add_patch(q1)
    ax.text(5.7, 6.55, "Q1: Xu huong doanh thu theo ngay",
            ha="center", va="center", fontsize=8, fontweight="bold", color=C["accent"])
    # Mini bar chart
    np.random.seed(42)
    for i in range(12):
        bx = 3.7 + i * 0.35
        bh = np.random.uniform(0.3, 1.2)
        bar = FancyBboxPatch((bx, 4.8), 0.25, bh,
                             boxstyle="round,pad=0.02",
                             facecolor=C["accent"] + "80", edgecolor="none")
        ax.add_patch(bar)
    ax.text(5.7, 4.7, "Jan  ───────────────────────── Dec", ha="center",
            fontsize=5.5, color=C["text_dim"])

    # Q2 — Zone Performance (bar + scatter)
    q2 = FancyBboxPatch((8.5, 4.5), 5.0, 2.3,
                        boxstyle="round,pad=0.1",
                        facecolor=C["card"], edgecolor=C["green"],
                        linewidth=1)
    ax.add_patch(q2)
    ax.text(11.0, 6.55, "Q2: Hieu suat theo khu vuc",
            ha="center", va="center", fontsize=8, fontweight="bold", color=C["green"])
    # Mini scatter
    np.random.seed(12)
    for i in range(8):
        sx = 9.0 + np.random.uniform(0, 4)
        sy = 4.8 + np.random.uniform(0, 1.2)
        circle = plt.Circle((sx, sy), 0.08, color=C["green"] + "80")
        ax.add_patch(circle)
    ax.text(11.0, 4.7, "Pickups  ──────────── Revenue",
            ha="center", fontsize=5.5, color=C["text_dim"])

    # Q3 — Hourly Patterns (bar + line)
    q3 = FancyBboxPatch((3.2, 1.5), 5.0, 2.7,
                        boxstyle="round,pad=0.1",
                        facecolor=C["card"], edgecolor=C["yellow"],
                        linewidth=1)
    ax.add_patch(q3)
    ax.text(5.7, 3.95, "Q3: Nhu cau theo gio",
            ha="center", va="center", fontsize=8, fontweight="bold", color=C["yellow"])
    # Mini hour bars
    for i in range(24):
        bx = 3.6 + i * 0.18
        bh = np.random.uniform(0.1, 1.0) if i < 24 else 0.1
        bar = FancyBboxPatch((bx, 1.8), 0.12, bh,
                             boxstyle="round,pad=0.01",
                             facecolor=C["yellow"] + "60", edgecolor="none")
        ax.add_patch(bar)
    ax.text(5.7, 1.7, "0h  ──────── Peak: 18h ──────── 23h",
            ha="center", fontsize=5.5, color=C["text_dim"])

    # DQ Panel
    dq = FancyBboxPatch((8.5, 1.5), 5.0, 2.7,
                        boxstyle="round,pad=0.1",
                        facecolor=C["card"], edgecolor=C["purple"],
                        linewidth=1)
    ax.add_patch(dq)
    ax.text(11.0, 3.95, "Data Quality Results",
            ha="center", va="center", fontsize=8, fontweight="bold", color=C["purple"])
    # DQ stats
    ax.text(9.3, 3.3, "[PASS]:", ha="left", fontsize=8, color=C["green"])
    ax.text(11.5, 3.3, "15", ha="left", fontsize=10, fontweight="bold", color=C["green"])
    ax.text(9.3, 2.8, "[FAIL]:", ha="left", fontsize=8, color=C["red"])
    ax.text(11.5, 2.8, "3", ha="left", fontsize=10, fontweight="bold", color=C["red"])
    ax.text(9.3, 2.2, "Pass Rate: 83.3%", ha="left", fontsize=8, color=C["text_dim"])
    ax.text(9.3, 1.8, "18 checks total", ha="left", fontsize=7, color=C["text_dim"])

    save(fig, "dashboard_mockup.png")


# ═══════════════════════════════════════════════════════════════
# MAIN — Generate All Diagrams
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import sys, io
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")
    print("Generating architecture diagrams...\n")

    draw_system_architecture()
    draw_medallion()
    draw_data_flow()
    draw_dag_pipeline()
    draw_star_schema()
    draw_docker_services()
    draw_dashboard_mockup()

    print(f"\nAll 7 diagrams saved to {OUT}/")
