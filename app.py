from datetime import datetime, timedelta
import io
import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
import streamlit as st

st.set_page_config(page_title="DEVL Procurement Delay ETL", layout="wide")

EXPECTED_STAGES = [
    "Purchase Request",
    "Approval",
    "Purchase Order",
    "Receipt",
    "Invoice",
]
STAGE_ORDER = {stage: idx + 1 for idx, stage in enumerate(EXPECTED_STAGES)}


def generate_sample_procurement_csv() -> pd.DataFrame:
    """Generates a realistic synthetic procurement log CSV with planted issues."""
    base = datetime(2026, 10, 1, 9, 0, 0)
    rows = [
        
        ("REQ-201", "Purchase Request", base + timedelta(days=0, hours=1), "Computer Science", "Lab Equipment", "Normal"),
        ("REQ-201", "Approval", base + timedelta(days=3, hours=4), "Computer Science", "Lab Equipment", "Normal"),
        ("REQ-201", "Purchase Order", base + timedelta(days=4, hours=2), "Computer Science", "Lab Equipment", "Normal"),
        ("REQ-201", "Receipt", base + timedelta(days=7, hours=5), "Computer Science", "Lab Equipment", "Normal"),
        ("REQ-201", "Invoice", base + timedelta(days=8, hours=3), "Computer Science", "Lab Equipment", "Normal"),
        
        ("REQ-201", "Invoice", base + timedelta(days=8, hours=3), "Computer Science", "Lab Equipment", "Normal"),

        
        ("REQ-202", "Purchase Request", base + timedelta(days=1, hours=2), "Administration", "Software", "Normal"),
        ("REQ-202", "Approval", base + timedelta(days=2, hours=1), "Administration", "Software", "Reopened"),
        ("REQ-202", "Approval", base + timedelta(days=7, hours=6), "Administration", "Software", "Reopened"),
        ("REQ-202", "Purchase Order", base + timedelta(days=8, hours=4), "Administration", "Software", "Normal"),
        ("REQ-202", "Receipt", base + timedelta(days=10, hours=2), "Administration", "Software", "Normal"),
        ("REQ-202", "Invoice", base + timedelta(days=11, hours=5), "Administration", "Software", "Normal"),

        
        ("REQ-203", "Purchase Request", base + timedelta(days=2, hours=0), "Labs", "Stationery", "Normal"),
        ("REQ-203", "Purchase Order", base + timedelta(days=3, hours=3), "Labs", "Stationery", "Normal"),
        ("REQ-203", "Invoice", None, "Labs", "Stationery", "Normal"),

        
        ("REQ-204", "Purchase Request", base + timedelta(days=3, hours=1), "Facilities", "Maintenance", "Normal"),
        ("REQ-204", "Approval", base + timedelta(days=4, hours=2), "Facilities", "Maintenance", "Normal"),
        ("REQ-204", "Purchase Order", base + timedelta(days=4, hours=6), "Facilities", "Maintenance", "Normal"),
        ("REQ-204", "Receipt", base + timedelta(days=12, hours=4), "Facilities", "Maintenance", "Normal"),
        ("REQ-204", "Invoice", base + timedelta(days=13, hours=2), "Facilities", "Maintenance", "Normal"),
        
        ("REQ-204", "Approval", base + timedelta(days=4, hours=2), "Facilities", "Maintenance", "Normal"),

        
        ("REQ-205", "Purchase Request", base + timedelta(days=4, hours=0), "Computer Science", "Software", "Normal"),
        ("REQ-205", "Approval", base + timedelta(days=5, hours=3), "Computer Science", "Software", "Reopened"),
        ("REQ-205", "Approval", base + timedelta(days=8, hours=1), "Computer Science", "Software", "Normal"),
        ("REQ-205", "Purchase Order", base + timedelta(days=9, hours=4), "Computer Science", "Software", "Normal"),
        ("REQ-205", "Receipt", base + timedelta(days=11, hours=0), "Computer Science", "Software", "Normal"),
        ("REQ-205", "Invoice", base + timedelta(days=12, hours=2), "Computer Science", "Software", "Normal"),

        
        ("REQ-206", "Purchase Request", base + timedelta(days=5, hours=2), "Administration", "Stationery", "Normal"),
        ("REQ-206", "Receipt", base + timedelta(days=4, hours=5), "Administration", "Stationery", "Normal"),
        ("REQ-206", "Invoice", base + timedelta(days=9, hours=1), "Administration", "Stationery", "Normal"),
    ]

    df = pd.DataFrame(
        rows,
        columns=["request_id", "stage", "timestamp", "department", "category", "status"],
    )
    df["timestamp"] = df["timestamp"].apply(
        lambda x: x.strftime("%Y-%m-%d %H:%M:%S") if pd.notna(x) else ""
    )
    return df


def run_etl(raw_df: pd.DataFrame):
    df = raw_df.copy()
    initial_rows = len(df)
    initial_nulls = int(df.isna().sum().sum())

    
    for col in ["request_id", "stage", "department", "category", "status"]:
        if col in df.columns:
            df[col] = df[col].fillna("").astype(str).str.strip()
        else:
            df[col] = "Unknown" if col != "status" else "Normal"

    
    df["timestamp_clean"] = df["timestamp"].replace("", pd.NA) if "timestamp" in df.columns else pd.NA
    df["ts_parsed"] = pd.to_datetime(df["timestamp_clean"], errors="coerce")

    
    dedup_cols = ["request_id", "stage", "timestamp_clean", "department", "category", "status"]
    df = df.drop_duplicates(subset=dedup_cols).copy()
    duplicates_removed = initial_rows - len(df)

    
    df["department"] = df["department"].replace("", "Unspecified")
    df["category"] = df["category"].replace("", "Unspecified")
    df["status"] = df["status"].replace("", "Normal")

    
    df = df.sort_values(["request_id", "ts_parsed"], na_position="last").reset_index(drop=True)

    stage_rows = []
    request_rows = []

    for req_id, grp in df.groupby("request_id", sort=False):
        grp = grp.reset_index(drop=True)
        dept = grp["department"].iloc[0]
        cat = grp["category"].iloc[0]

        is_reopened = (
            grp["status"].str.lower().eq("reopened").any()
            or grp["stage"].duplicated().any()
        )

        prev_valid_ts = None
        prev_stage_rank = 0
        req_anomalies = []

        for idx, row in grp.iterrows():
            stage = row["stage"]
            curr_ts = row["ts_parsed"]
            curr_rank = STAGE_ORDER.get(stage, 99)

            missing_ts = pd.isna(curr_ts)
            skipped_stage = (
                curr_rank != 99
                and prev_stage_rank != 0
                and curr_rank > prev_stage_rank + 1
            )
            out_of_order = (
                not missing_ts
                and prev_valid_ts is not None
                and not pd.isna(prev_valid_ts)
                and curr_ts < prev_valid_ts
            )

            flags = []
            if missing_ts:
                flags.append("Missing Timestamp")
            if skipped_stage:
                flags.append("Skipped Stage / Missing Transition")
            if out_of_order:
                flags.append("Out-of-Order Timestamp")

            req_anomalies.extend(flags)

            duration_hours = None
            if (
                not missing_ts
                and prev_valid_ts is not None
                and not pd.isna(prev_valid_ts)
                and not out_of_order
            ):
                duration_hours = round((curr_ts - prev_valid_ts).total_seconds() / 3600, 2)

            stage_rows.append({
                "request_id": req_id,
                "department": dept,
                "category": cat,
                "step_order": idx + 1,
                "stage": stage,
                "timestamp": curr_ts,
                "duration_hours": duration_hours,
                "reopened": is_reopened,
                "flags": ", ".join(flags) if flags else "Clean",
            })

            if not missing_ts:
                prev_valid_ts = curr_ts
            if curr_rank != 99:
                prev_stage_rank = curr_rank

        valid_times = grp["ts_parsed"].dropna()
        turnaround_hours = (
            round((valid_times.max() - valid_times.min()).total_seconds() / 3600, 2)
            if len(valid_times) >= 2
            else None
        )

        request_rows.append({
            "request_id": req_id,
            "department": dept,
            "category": cat,
            "reconstructed_path": " -> ".join(grp["stage"].tolist()),
            "reopened": is_reopened,
            "total_turnaround_hours": turnaround_hours,
            "anomaly_count": len(req_anomalies),
            "detected_issues": ", ".join(sorted(set(req_anomalies))) if req_anomalies else "None",
        })

    stage_df = pd.DataFrame(stage_rows)
    summary_df = pd.DataFrame(request_rows)
    anomalies_df = stage_df[stage_df["flags"] != "Clean"].copy()

    metrics = {
        "initial_rows": initial_rows,
        "initial_nulls": initial_nulls,
        "duplicates_removed": duplicates_removed,
        "cleaned_rows": len(df),
        "unique_requests": len(summary_df),
        "reopened_requests": int(summary_df["reopened"].sum()),
        "flagged_events": len(anomalies_df),
    }
    return df, stage_df, summary_df, anomalies_df, metrics


def draw_pipeline_diagram(metrics: dict):
    fig, ax = plt.subplots(figsize=(10, 3.2))
    fig.patch.set_facecolor("#0e1117")
    ax.set_facecolor("#0e1117")
    ax.set_xlim(0, 10)
    ax.set_ylim(0, 3.2)
    ax.axis("off")

    boxes = [
        ("1. Extract", f"CSV Input\nRaw Rows: {metrics['initial_rows']}", "#1f4e78"),
        ("2. Transform", f"Clean + Paths\nClean Rows: {metrics['cleaned_rows']}", "#234e52"),
        ("3. Load", f"Cleaned CSVs\nAnomalies: {metrics['flagged_events']}", "#553c9a"),
        ("4. Visualize", f"Delay Charts\nReopened: {metrics['reopened_requests']}", "#744210"),
    ]

    x_positions = [0.4, 2.8, 5.2, 7.6]
    for (title, subtitle, color), x in zip(boxes, x_positions):
        box = FancyBboxPatch(
            (x, 0.7),
            1.9,
            1.7,
            boxstyle="round,pad=0.12,rounding_size=0.18",
            facecolor=color,
            edgecolor="#90cdf4",
            linewidth=1.2,
        )
        ax.add_patch(box)
        ax.text(x + 0.95, 1.9, title, color="white", fontsize=11, fontweight="bold", ha="center", va="center")
        ax.text(x + 0.95, 1.25, subtitle, color="#e2e8f0", fontsize=9, ha="center", va="center")

    for i in range(len(x_positions) - 1):
        arrow = FancyArrowPatch(
            (x_positions[i] + 2.02, 1.55),
            (x_positions[i + 1] - 0.12, 1.55),
            arrowstyle="->,head_width=6,head_length=6",
            color="#63b3ed",
            linewidth=1.8,
        )
        ax.add_patch(arrow)

    plt.tight_layout()
    return fig


def draw_delay_cause_diagram(stage_df: pd.DataFrame, summary_df: pd.DataFrame):
    fig, ax = plt.subplots(figsize=(10, 4.2))
    fig.patch.set_facecolor("#0e1117")
    ax.set_facecolor("#0e1117")
    ax.set_xlim(0, 10)
    ax.set_ylim(0, 4.2)
    ax.axis("off")

    causes = [
        ("Approval Bottlenecks", "Multi-step sign-off &\nreopened loops", "#742a2a"),
        ("Missing / Skipped Steps", "Skipped stages or\nblank timestamps", "#744210"),
        ("Receipt / Delivery Lag", "Vendor/fulfillment &\ndepartment differences", "#234e52"),
    ]
    y_positions = [2.9, 1.65, 0.4]

    for (title, desc, color), y in zip(causes, y_positions):
        b = FancyBboxPatch(
            (0.4, y),
            3.3,
            0.95,
            boxstyle="round,pad=0.08,rounding_size=0.15",
            facecolor=color,
            edgecolor="#f6ad55",
            linewidth=1.1,
        )
        ax.add_patch(b)
        ax.text(2.05, y + 0.62, title, color="white", fontsize=10, fontweight="bold", ha="center", va="center")
        ax.text(2.05, y + 0.25, desc, color="#edf2f7", fontsize=8.5, ha="center", va="center")

    mid_box = FancyBboxPatch(
        (4.5, 1.15),
        2.1,
        1.9,
        boxstyle="round,pad=0.1,rounding_size=0.18",
        facecolor="#1a365d",
        edgecolor="#63b3ed",
        linewidth=1.3,
    )
    ax.add_patch(mid_box)
    ax.text(5.55, 2.35, "Procurement\nDelay Engine", color="white", fontsize=10.5, fontweight="bold", ha="center", va="center")
    ax.text(5.55, 1.65, "Path & Duration\nAnalysis", color="#bee3f8", fontsize=8.5, ha="center", va="center")

    valid_stages = stage_df.dropna(subset=["duration_hours"])
    slowest_stage = (
        valid_stages.groupby("stage")["duration_hours"].mean().idxmax()
        if not valid_stages.empty else "N/A"
    )

    valid_depts = summary_df.dropna(subset=["total_turnaround_hours"])
    slowest_dept = (
        valid_depts.groupby("department")["total_turnaround_hours"].mean().idxmax()
        if not valid_depts.empty else "N/A"
    )

    out_box = FancyBboxPatch(
        (7.4, 1.15),
        2.2,
        1.9,
        boxstyle="round,pad=0.1,rounding_size=0.18",
        facecolor="#22543d",
        edgecolor="#68d391",
        linewidth=1.3,
    )
    ax.add_patch(out_box)
    ax.text(8.5, 2.45, "Top Delay Impact", color="white", fontsize=10, fontweight="bold", ha="center", va="center")
    ax.text(8.5, 1.75, f"Stage: {slowest_stage}\nDept: {slowest_dept}", color="#c6f6d5", fontsize=8.5, ha="center", va="center")

    for y in y_positions:
        ax.add_patch(
            FancyArrowPatch(
                (3.78, y + 0.47),
                (4.42, 2.1),
                arrowstyle="->,head_width=5,head_length=5",
                color="#f6ad55",
                linewidth=1.4,
            )
        )
    ax.add_patch(
        FancyArrowPatch(
            (6.68, 2.1),
            (7.32, 2.1),
            arrowstyle="->,head_width=5,head_length=5",
            color="#68d391",
            linewidth=1.6,
        )
    )

    plt.tight_layout()
    return fig


def build_visuals_pdf_report(metrics: dict, stage_df: pd.DataFrame, summary_df: pd.DataFrame) -> bytes:
    """Generates a multi-page PDF visuals & analytics report using matplotlib."""
    buf = io.BytesIO()
    with PdfPages(buf) as pdf:
        
        fig = plt.figure(figsize=(11, 8.5))
        fig.suptitle(
            "Procurement Approval Delay Analysis — Visuals & ETL Report",
            fontsize=15,
            fontweight="bold",
            y=0.96,
        )

        kpi_text = (
            f"Raw Rows Extracted: {metrics['initial_rows']}    |    "
            f"Duplicates Removed: {metrics['duplicates_removed']}    |    "
            f"Cleaned Rows: {metrics['cleaned_rows']}\n"
            f"Unique Requests: {metrics['unique_requests']}    |    "
            f"Reopened Requests: {metrics['reopened_requests']}    |    "
            f"Flagged Step Anomalies: {metrics['flagged_events']}"
        )
        fig.text(
            0.5,
            0.89,
            kpi_text,
            ha="center",
            va="center",
            fontsize=10,
            bbox=dict(boxstyle="round,pad=0.5", facecolor="#edf2f7", edgecolor="#cbd5e0"),
        )

        ax1 = fig.add_subplot(2, 2, 3)
        stage_dur = (
            stage_df.dropna(subset=["duration_hours"])
            .groupby("stage")["duration_hours"]
            .mean()
            .sort_values(ascending=True)
        )
        if not stage_dur.empty:
            stage_dur.plot(kind="barh", ax=ax1, color="#2b6cb0")
            ax1.set_title("Avg Duration by Stage (Hours)", fontsize=10, fontweight="bold")
            ax1.set_xlabel("Hours")
            ax1.bar_label(ax1.containers[0], fmt="%.1f", padding=3, fontsize=8)

        ax2 = fig.add_subplot(2, 2, 4)
        dept_turn = (
            summary_df.dropna(subset=["total_turnaround_hours"])
            .groupby("department")["total_turnaround_hours"]
            .mean()
            .sort_values(ascending=True)
        )
        if not dept_turn.empty:
            dept_turn.plot(kind="barh", ax=ax2, color="#2f855a")
            ax2.set_title("Avg Total Turnaround by Dept (Hours)", fontsize=10, fontweight="bold")
            ax2.set_xlabel("Hours")
            ax2.bar_label(ax2.containers[0], fmt="%.1f", padding=3, fontsize=8)

        plt.tight_layout(rect=[0.03, 0.03, 0.97, 0.84])
        pdf.savefig(fig)
        plt.close(fig)

        
        fig2, ax_tbl = plt.subplots(figsize=(11, 8.5))
        ax_tbl.axis("off")
        ax_tbl.set_title(
            "Reconstructed Approval Paths & Detected Delay Issues",
            fontsize=13,
            fontweight="bold",
            pad=16,
        )

        display_cols = [
            "request_id",
            "department",
            "category",
            "reopened",
            "total_turnaround_hours",
            "detected_issues",
        ]
        table_data = summary_df[display_cols].fillna("N/A").astype(str)

        tbl = ax_tbl.table(
            cellText=table_data.values,
            colLabels=["Request ID", "Department", "Category", "Reopened", "Turnaround (h)", "Detected Issues"],
            loc="upper center",
            cellLoc="left",
        )
        tbl.auto_set_font_size(False)
        tbl.set_fontsize(8.5)
        tbl.scale(1, 1.5)

        plt.tight_layout()
        pdf.savefig(fig2)
        plt.close(fig2)

    buf.seek(0)
    return buf.getvalue()



st.sidebar.title("EASE OF ACCESS")
page = st.sidebar.radio(
    "Select View",
    ["ETL & Analytics", "Project Pipeline", "Delay & Cause Diagram"],
)


if "working_df" not in st.session_state:
    st.session_state.working_df = generate_sample_procurement_csv()

if page == "ETL & Analytics":
    st.title("Procurement Approval Delay Analysis")
    st.caption("DEVL Mini Project — CSV Extraction, Dataset Definition, Cleaning, Path Reconstruction & Delay Analytics")

    
    st.header("1. Extract: Upload CSV or Use Sample Data")
    col_up, col_sample = st.columns([3, 1])

    with col_up:
        uploaded_file = st.file_uploader("Upload Procurement Log CSV", type=["csv"])

    with col_sample:
        st.write("")
        st.write("")
        if st.button("Load Sample CSV", use_container_width=True):
            st.session_state.working_df = generate_sample_procurement_csv()

    if uploaded_file is not None:
        st.session_state.working_df = pd.read_csv(uploaded_file)

    raw_df = st.session_state.working_df

    st.markdown("**Raw Extracted Preview**")
    st.dataframe(raw_df.head(15), use_container_width=True)

    
    st.header("2. Dataset Definition & Baseline Measures")
    schema_df = pd.DataFrame({
        "Column": raw_df.columns,
        "Data Type": raw_df.dtypes.astype(str).values,
        "Non-Null Count": raw_df.notna().sum().values,
        "Missing / Empty Count": [
            int((raw_df[c].isna() | (raw_df[c].astype(str).str.strip() == "")).sum())
            for c in raw_df.columns
        ],
    })
    st.dataframe(schema_df, use_container_width=True)

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Raw Rows", len(raw_df))
    m2.metric("Columns", len(raw_df.columns))
    m3.metric("Distinct Request IDs", raw_df["request_id"].nunique() if "request_id" in raw_df.columns else 0)
    m4.metric("Exact Duplicate Rows", int(raw_df.duplicated().sum()))

    
    cleaned_events_df, stage_df, summary_df, anomalies_df, metrics = run_etl(raw_df)

    st.header("3. Transform & Load: Cleaning, Paths & Exportable Datasets")
    t1, t2, t3, t4 = st.columns(4)
    t1.metric("Duplicates Removed", metrics["duplicates_removed"])
    t2.metric("Clean Event Rows", metrics["cleaned_rows"])
    t3.metric("Reopened Requests", metrics["reopened_requests"])
    t4.metric("Flagged Step Anomalies", metrics["flagged_events"])

    tab_paths, tab_anomalies, tab_clean = st.tabs([
        "Reconstructed Paths & Turnaround",
        "Flagged Missing Transitions / Issues",
        "Cleaned Event Dataset (Load)",
    ])

    with tab_paths:
        st.dataframe(summary_df, use_container_width=True)
        st.download_button(
            "Download Request Turnaround & Paths CSV",
            summary_df.to_csv(index=False).encode("utf-8"),
            file_name="procurement_turnaround_summary.csv",
            mime="text/csv",
        )

    with tab_anomalies:
        st.dataframe(anomalies_df, use_container_width=True)
        st.download_button(
            "Download Flagged Anomalies CSV",
            anomalies_df.to_csv(index=False).encode("utf-8"),
            file_name="procurement_flagged_transitions.csv",
            mime="text/csv",
        )

    with tab_clean:
        st.dataframe(stage_df, use_container_width=True)
        st.download_button(
            "Download Cleaned Stage-Level CSV",
            stage_df.to_csv(index=False).encode("utf-8"),
            file_name="procurement_cleaned_stages.csv",
            mime="text/csv",
        )

   
    st.header("4. Visualizations: Cleaned Data & Procurement Delay Causes")

    vis_tab1, vis_tab2 = st.tabs(["Procurement Delay Causes", "Cleaned Dataset Overview"])

    with vis_tab1:
        c_left, c_right = st.columns(2)

        with c_left:
            st.subheader("Average Duration by Stage (Hours)")
            stage_dur = (
                stage_df.dropna(subset=["duration_hours"])
                .groupby("stage")["duration_hours"]
                .mean()
                .sort_values(ascending=True)
            )
            if not stage_dur.empty:
                fig, ax = plt.subplots(figsize=(6, 4))
                stage_dur.plot(kind="barh", ax=ax, color="#2b6cb0")
                ax.set_xlabel("Avg Hours Since Previous Stage")
                ax.set_ylabel("Stage")
                ax.bar_label(ax.containers[0], fmt="%.1f", padding=3, fontsize=8)
                plt.tight_layout()
                st.pyplot(fig)
            else:
                st.info("Not enough valid timestamps to compute stage durations.")

        with c_right:
            st.subheader("Average Total Turnaround by Department (Hours)")
            dept_turn = (
                summary_df.dropna(subset=["total_turnaround_hours"])
                .groupby("department")["total_turnaround_hours"]
                .mean()
                .sort_values(ascending=True)
            )
            if not dept_turn.empty:
                fig, ax = plt.subplots(figsize=(6, 4))
                dept_turn.plot(kind="barh", ax=ax, color="#2f855a")
                ax.set_xlabel("Avg Total Turnaround (Hours)")
                ax.set_ylabel("Department")
                ax.bar_label(ax.containers[0], fmt="%.1f", padding=3, fontsize=8)
                plt.tight_layout()
                st.pyplot(fig)
            else:
                st.info("Not enough valid timestamps to compute turnaround times.")

        st.subheader("Average Turnaround (Hours) by Department & Category")
        pivot_df = summary_df.pivot_table(
            index="department",
            columns="category",
            values="total_turnaround_hours",
            aggfunc="mean",
        ).round(2)
        st.dataframe(pivot_df, use_container_width=True)

    with vis_tab2:
        o_left, o_right = st.columns(2)

        with o_left:
            st.subheader("Requests by Category")
            cat_counts = summary_df["category"].value_counts()
            fig, ax = plt.subplots(figsize=(6, 4))
            cat_counts.plot(kind="bar", ax=ax, color="#6b46c1")
            ax.set_ylabel("Number of Requests")
            ax.set_xlabel("Category")
            ax.bar_label(ax.containers[0], padding=3, fontsize=8)
            plt.xticks(rotation=25, ha="right")
            plt.tight_layout()
            st.pyplot(fig)

        with o_right:
            st.subheader("Normal vs. Reopened Requests")
            reopen_counts = summary_df["reopened"].map({False: "Normal", True: "Reopened"}).value_counts()
            fig, ax = plt.subplots(figsize=(6, 4))
            reopen_counts.plot(kind="bar", ax=ax, color=["#3182ce", "#dd6b20"])
            ax.set_ylabel("Number of Requests")
            ax.set_xlabel("Workflow Status")
            ax.bar_label(ax.containers[0], padding=3, fontsize=8)
            plt.xticks(rotation=0)
            plt.tight_layout()
            st.pyplot(fig)

    
    st.divider()
    st.header("5. Export Final Deliverables (Cleaned Dataset & Visuals Report)")
    st.write("Download the complete cleaned dataset from your session along with the compiled visuals report.")

    full_cleaned_df = stage_df.merge(
        summary_df[["request_id", "reconstructed_path", "total_turnaround_hours", "anomaly_count", "detected_issues"]],
        on="request_id",
        how="left",
    )
    pdf_report_bytes = build_visuals_pdf_report(metrics, stage_df, summary_df)

    dl_col1, dl_col2 = st.columns(2)
    with dl_col1:
        st.download_button(
            label="Download Cleaned Dataset (CSV)",
            data=full_cleaned_df.to_csv(index=False).encode("utf-8"),
            file_name="cleaned_procurement_dataset.csv",
            mime="text/csv",
            use_container_width=True,
        )
    with dl_col2:
        st.download_button(
            label="Download Visuals Report (PDF)",
            data=pdf_report_bytes,
            file_name="procurement_delay_visuals_report.pdf",
            mime="application/pdf",
            use_container_width=True,
        )

elif page == "Project Pipeline":
    _, stage_df, summary_df, _, metrics = run_etl(st.session_state.working_df)
    st.title("Project Pipeline Architecture")
    st.caption("End-to-End ETL & Analytics Flow with Live Counts from Active Dataset")

    st.pyplot(draw_pipeline_diagram(metrics))

    st.markdown("### Pipeline Stages Breakdown")
    st.markdown(
        "* **Extract:** Reads user-uploaded or sample procurement CSV logs into a raw DataFrame and inspects schema and missing/duplicate counts.\n"
        "* **Transform:** Trims text fields, drops exact duplicates, parses timestamps, reconstructs stage paths per `request_id`, flags reopened/missing/out-of-order steps, and computes durations.\n"
        "* **Load:** Produces cleaned event/summary tables and downloadable CSVs for downstream analysis.\n"
        "* **Visualize:** Plots stage bottlenecks, department/category turnaround times, and workflow/anomaly distributions."
    )

elif page == "Delay & Cause Diagram":
    _, stage_df, summary_df, _, _ = run_etl(st.session_state.working_df)
    st.title("Procurement Delay & Root-Cause Diagram")
    st.caption("Visual Mapping of Procurement Delay Drivers to Stage & Department Metrics")

    st.pyplot(draw_delay_cause_diagram(stage_df, summary_df))

    col_d1, col_d2 = st.columns(2)
    with col_d1:
        st.subheader("Stage Duration Breakdown (Hours)")
        stage_dur = (
            stage_df.dropna(subset=["duration_hours"])
            .groupby("stage")["duration_hours"]
            .mean()
            .sort_values(ascending=True)
        )
        if not stage_dur.empty:
            fig, ax = plt.subplots(figsize=(6, 3.8))
            stage_dur.plot(kind="barh", ax=ax, color="#2b6cb0")
            ax.set_xlabel("Avg Hours Since Previous Stage")
            ax.bar_label(ax.containers[0], fmt="%.1f", padding=3, fontsize=8)
            plt.tight_layout()
            st.pyplot(fig)

    with col_d2:
        st.subheader("Department Turnaround Breakdown (Hours)")
        dept_turn = (
            summary_df.dropna(subset=["total_turnaround_hours"])
            .groupby("department")["total_turnaround_hours"]
            .mean()
            .sort_values(ascending=True)
        )
        if not dept_turn.empty:
            fig, ax = plt.subplots(figsize=(6, 3.8))
            dept_turn.plot(kind="barh", ax=ax, color="#2f855a")
            ax.set_xlabel("Avg Total Turnaround (Hours)")
            ax.bar_label(ax.containers[0], fmt="%.1f", padding=3, fontsize=8)
            plt.tight_layout()
            st.pyplot(fig)