"""
Real-Time Customer Incident Intelligence Dashboard

Reads the pre-aggregated data written by the serving Lambda from Redis:

- metrics:kpi             hash    KPI name -> value
- tickets:recent          string  JSON list of recent tickets
- tickets:priority_queue  string  JSON list of priority tickets
- analytics:status        hash    status -> count
- analytics:category      hash    category -> JSON {count, avg_resolution_time_hours}
- analytics:channel       hash    channel -> count
- analytics:country       hash    country -> count
- meta:last_updated       string  timestamp of the gold file

Environment variables: REDIS_HOST (default localhost), REDIS_PORT (default 6379).
"""

import json
import os
from typing import Any, Dict, List

import pandas as pd
import redis
import streamlit as st

@st.cache_resource
def get_redis() -> redis.Redis:
    return redis.Redis(
        host=os.environ.get("REDIS_HOST", "localhost"),
        port=int(os.environ.get("REDIS_PORT", "6379")),
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
    )


def to_number(value: Any) -> Any:
    """Turn a Redis string into an int or float when it looks like one."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return value
    return int(number) if number.is_integer() else number


def read_hash(r: redis.Redis, key: str) -> Dict[str, str]:
    return r.hgetall(key) or {}


def read_json_list(r: redis.Redis, key: str) -> List[Dict[str, Any]]:
    raw = r.get(key)
    if not raw:
        return []
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return []
    return data if isinstance(data, list) else []


def counts_series(mapping: Dict[str, str]) -> pd.Series:
    """Hash of label -> count as a numeric Series, largest first."""
    series = pd.Series({k: to_number(v) for k, v in mapping.items()}, dtype="float64")
    return series.sort_values(ascending=False)


def format_kpi(name: str, value: str) -> str:
    if value == "":
        return "n/a"
    number = to_number(value)
    if isinstance(number, float):
        text = f"{number:,.1f}"
    elif isinstance(number, int):
        text = f"{number:,}"
    else:
        text = str(number)
    return f"{text}h" if "hours" in name.lower() else text


def main() -> None:
    st.set_page_config(page_title="Incident Intelligence Dashboard", layout="wide")

    # --------------------------------------------------------------------------
    # Header and connection check
    # --------------------------------------------------------------------------

    st.title("Real-Time Customer Incident Intelligence")

    r = get_redis()
    try:
        r.ping()
    except Exception as exc:
        st.error(f"Failed to connect to Redis: {exc}")
        st.stop()

    with st.sidebar:
        st.button("Refresh data")  # any click reruns the script and re-reads Redis
        st.caption("Streamlit does not poll. Click to reload the latest data from Redis.")

    kpis = read_hash(r, "metrics:kpi")
    recent = read_json_list(r, "tickets:recent")
    priority = read_json_list(r, "tickets:priority_queue")
    status = read_hash(r, "analytics:status")
    category = read_hash(r, "analytics:category")
    channel = read_hash(r, "analytics:channel")
    country = read_hash(r, "analytics:country")
    last_updated = r.get("meta:last_updated")

    if not (kpis or recent or priority or status or category or channel or country):
        st.warning("Redis has no dashboard data yet. Run the pipeline so the serving Lambda can fill it.")
        st.stop()

    st.caption(f"Data as of {last_updated}" if last_updated else "Data timestamp unavailable")

    # --------------------------------------------------------------------------
    # KPI tiles
    # --------------------------------------------------------------------------

    if kpis:
        columns = st.columns(min(len(kpis), 4))
        for index, (name, value) in enumerate(kpis.items()):
            label = name.replace("_", " ").title()
            columns[index % len(columns)].metric(label, format_kpi(name, value))

    st.divider()

    # --------------------------------------------------------------------------
    # Tabs
    # --------------------------------------------------------------------------

    tab_overview, tab_priority, tab_analytics = st.tabs(["Overview", "Priority queue", "Analytics"])

    with tab_overview:
        left, right = st.columns([2, 1])
        with left:
            st.subheader("Recent tickets")
            if recent:
                st.dataframe(pd.DataFrame(recent), use_container_width=True, hide_index=True)
            else:
                st.info("No recent tickets.")
        with right:
            st.subheader("Tickets by status")
            if status:
                st.bar_chart(counts_series(status))
            else:
                st.info("No status data.")

    with tab_priority:
        st.subheader("High-priority unresolved tickets")
        if priority:
            st.caption(f"{len(priority)} tickets")
            st.dataframe(pd.DataFrame(priority), use_container_width=True, hide_index=True)
        else:
            st.info("The priority queue is empty.")

    with tab_analytics:
        col_a, col_b = st.columns(2)
        with col_a:
            st.subheader("Tickets by category")
            if category:
                rows = []
                for name, raw in category.items():
                    try:
                        detail = json.loads(raw)
                    except json.JSONDecodeError:
                        detail = {}
                    rows.append(
                        {
                            "category": name,
                            "count": to_number(detail.get("count")),
                            "avg_resolution_time_hours": to_number(detail.get("avg_resolution_time_hours")),
                        }
                    )
                frame = pd.DataFrame(rows)
                frame["count"] = pd.to_numeric(frame["count"], errors="coerce")
                frame["avg_resolution_time_hours"] = pd.to_numeric(
                    frame["avg_resolution_time_hours"], errors="coerce"
                )
                frame = frame.sort_values("count", ascending=False)
                st.bar_chart(frame.set_index("category")["count"])
                st.dataframe(frame, use_container_width=True, hide_index=True)
            else:
                st.info("No category data.")
        with col_b:
            st.subheader("Tickets by channel")
            if channel:
                st.bar_chart(counts_series(channel))
            else:
                st.info("No channel data.")
            st.subheader("Tickets by country")
            if country:
                st.bar_chart(counts_series(country))
            else:
                st.info("No country data.")


# Streamlit runs this file as __main__. Importing it (as the tests do) only loads the
# helper functions and does not try to reach Redis.
if __name__ == "__main__":
    main()