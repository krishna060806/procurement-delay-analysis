# Procurement Approval Delay Analysis

An end-to-end Extract, Transform, Load (ETL) and workflow analytics web application built with **Python**, **Pandas**, **Matplotlib**, and **Streamlit**. It cleans raw procurement event logs, reconstructs chronological approval paths, detects workflow anomalies, and visualizes delay bottlenecks across stages, departments, and categories.

## Key Features
- **CSV Extraction & Schema Profiling:** Upload custom procurement event logs or run the built-in benchmark dataset (822 raw records across 155 requests) to inspect column types, non-null counts, missing values, and exact duplicates.
- **Automated ETL Cleaning:** Deduplicates repeated event records, standardizes text fields, and parses timestamps without fabricating missing dates.
- **Path Reconstruction & Reopen Detection:** Orders events chronologically per `request_id` (`Purchase Request -> Approval -> Purchase Order -> Receipt -> Invoice`) and flags reopened approval cycles.
- **Turnaround & Anomaly Auditing:** Computes stage-to-stage and end-to-end turnaround durations in hours while isolating missing timestamps, skipped stages, and out-of-order transitions.
- **Interactive Charts & Exportable Reports:** Generates stage/department delay bar charts, department-by-category turnaround matrices, ETL pipeline diagrams, and one-click CSV and PDF exports.

## Tech Stack
- **Python 3**
- **Streamlit** (Interactive UI & state management)
- **Pandas** (ETL cleaning, grouping, path reconstruction & pivot analysis)
- **Matplotlib** (Bar charts, workflow diagrams & multi-page PDF reports)

## Dataset Schema
| Column | Description |
| :--- | :--- |
| `request_id` | Unique procurement request identifier (e.g., `REQ-1001`) |
| `stage` | Lifecycle stage (`Purchase Request`, `Approval`, `Purchase Order`, `Receipt`, `Invoice`) |
| `timestamp` | Date and time when the stage event was logged |
| `department` | Requesting department (`Computer Science`, `Administration`, `Labs`, `Facilities`, `Finance`) |
| `category` | Procurement category (`Lab Equipment`, `Software`, `Stationery`, `Maintenance`, `Hardware`) |
| `status` | Workflow status indicator (`Normal`, `Reopened`, `Pending`) |

## Running Locally
```bash
pip install streamlit pandas matplotlib
streamlit run app.py

## LIVE DEMO 
https://procurement-delay-analysis.streamlit.app
