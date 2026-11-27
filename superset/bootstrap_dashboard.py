"""Create (or re-create) the EventGuard dashboard through Superset's REST API.

Idempotent: on every container start it deletes the previous "EventGuard" dashboard and
its "EG ·" charts and builds them again from this file, so the dashboard definition lives
in Git. scripts/export_dashboard.sh exports the result as a Superset ZIP for evidence.

The database connection uses the read-only bi_reader role, which can SELECT only the v_* views.
"""
from __future__ import annotations

import json
import os
import sys
import time

import requests

BASE = "http://localhost:8088"
PREFIX = "EG · "
SLUG = "eventguard"
DB_NAME = "EventGuard serving (read-only)"
LAST_2H = 'DATEADD(DATETIME("now"), -2, hour) : now'
LAST_DAY = 'DATEADD(DATETIME("now"), -1, day) : now'

DATASETS = ["v_aggregates_merged", "v_zone_occupancy", "v_live_alerts", "v_zone_summary",
            "v_batch_speed_correction", "v_pipeline_status", "v_quality_summary", "v_rejected_by_reason"]

HEADER_MD = """### EventGuard · live crowd operations
**ALL DATA IS SIMULATED.** Gate, food-court and parking events come from Python simulators.
Main Stage numbers are computer-vision *estimates* (mock mode unless YOLO is enabled), not unique-person counts.
Alert thresholds are illustrative, not safety-certified. Times are UTC, 1-minute windows.
Batch results are authoritative up to the merge boundary; the speed layer fills the minutes after it.
Auto-refresh: 10 s."""


def log(msg, **kw):
    print(json.dumps({"logger": "superset.bootstrap", "msg": msg, **kw}), flush=True)


class Api:
    def __init__(self):
        self.s = requests.Session()

    def wait_ready(self, timeout=300):
        end = time.time() + timeout
        while time.time() < end:
            try:
                if self.s.get(f"{BASE}/health", timeout=5).status_code == 200:
                    return
            except requests.RequestException:
                pass
            time.sleep(3)
        raise SystemExit("superset did not become healthy")

    def login(self):
        r = self.s.post(f"{BASE}/api/v1/security/login", json={
            "username": os.environ["SUPERSET_ADMIN_USER"], "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
            "provider": "db", "refresh": False}, timeout=30)
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        r = self.s.get(f"{BASE}/api/v1/security/csrf_token/", timeout=30)
        r.raise_for_status()
        self.s.headers.update({"X-CSRFToken": r.json()["result"], "Referer": BASE})

    def call(self, method, path, **kw):
        r = self.s.request(method, f"{BASE}/api/v1/{path}", timeout=60, **kw)
        if r.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
        return r.json() if r.content else {}

    def list(self, resource):
        return self.call("GET", f"{resource}/?q=(page_size:100)")["result"]


# ------------------------------------------------------------------ form-data helpers
def metric(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "hasCustomLabel": True,
            "optionName": "m_" + "".join(c for c in label.lower() if c.isalnum())}


def where_in(col, values):
    return {"expressionType": "SIMPLE", "clause": "WHERE", "subject": col, "operator": "IN",
            "comparator": list(values)}


def time_range(col, rng):
    return {"expressionType": "SIMPLE", "clause": "WHERE", "subject": col,
            "operator": "TEMPORAL_RANGE", "comparator": rng}


def timeseries(viz, ds, metrics, groupby=(), filters=(), rng=LAST_2H, y_title="", stack=False):
    return {"viz_type": viz, "datasource": f"{ds}__table", "x_axis": "window_start",
            "time_grain_sqla": "PT1M", "metrics": metrics, "groupby": list(groupby),
            "adhoc_filters": [time_range("window_start", rng), *filters], "row_limit": 10000,
            "show_legend": True, "legendOrientation": "top", "rich_tooltip": True,
            "y_axis_title": y_title, "y_axis_title_margin": 30, "y_axis_title_position": "Left",
            "x_axis_time_format": "%H:%M", "stack": "Stack" if stack else None,
            "truncate_metric": True, "markerEnabled": False, "zoomable": False,
            "color_scheme": "supersetColors"}


def table(ds, columns, order_by=None, row_limit=100, time_format="%Y-%m-%d %H:%M:%S"):
    fd = {"viz_type": "table", "datasource": f"{ds}__table", "query_mode": "raw",
          "all_columns": columns, "adhoc_filters": [], "row_limit": row_limit,
          "server_pagination": False, "table_timestamp_format": time_format,
          "include_search": False, "show_cell_bars": False}
    if order_by:
        fd["order_by_cols"] = [json.dumps([order_by, False])]
    return fd


def chart_specs(ds):
    return [
        ("Live occupancy by zone (% of capacity)", timeseries(
            "echarts_timeseries_line", ds["v_zone_occupancy"], [metric("MAX(utilisation_pct)", "% of capacity")],
            groupby=["zone_id"], y_title="% of capacity")),
        ("Active alerts (last 15 min)", table(
            ds["v_live_alerts"], ["window_start", "zone_id", "rule_id", "severity"],
            order_by="window_start", time_format="%H:%M")),
        ("Entries vs exits per minute (gates)", timeseries(
            "echarts_timeseries_bar", ds["v_aggregates_merged"],
            [metric("SUM(total_entries)", "Entries"), metric("SUM(total_exits)", "Exits")],
            filters=[where_in("source_type", ["gate"])], y_title="people per minute")),
        ("Parking utilisation %", timeseries(
            "echarts_timeseries_line", ds["v_zone_occupancy"], [metric("MAX(utilisation_pct)", "Utilisation %")],
            groupby=["zone_id"], filters=[where_in("source_type", ["parking"])], y_title="% of capacity")),
        ("Food-court queue length", timeseries(
            "echarts_timeseries_line", ds["v_aggregates_merged"], [metric("AVG(avg_queue_length)", "Queue length")],
            groupby=["zone_id"], filters=[where_in("source_type", ["food_court"])], y_title="people waiting")),
        ("Food-court wait time", timeseries(
            "echarts_timeseries_line", ds["v_aggregates_merged"], [metric("AVG(avg_wait_seconds)", "Wait (s)")],
            groupby=["zone_id"], filters=[where_in("source_type", ["food_court"])], y_title="seconds")),
        ("Batch vs speed correction (events per minute)", timeseries(
            "echarts_timeseries_bar", ds["v_batch_speed_correction"],
            [metric("SUM(event_count_correction)", "Batch minus speed")],
            groupby=["source_type"], rng=LAST_DAY, y_title="events", stack=True)),
        ("Pipeline status", table(
            ds["v_pipeline_status"], ["merge_boundary", "boundary_age_minutes", "last_batch_status",
                                      "last_batch_finished_at", "last_successful_batch_at", "stream_status",
                                      "stream_heartbeat", "speed_windows_after_boundary"])),
        ("Data quality counters", table(
            ds["v_quality_summary"], ["job", "metric_name", "metric_value", "last_recorded_at"])),
        ("Rejected events by reason", table(
            ds["v_rejected_by_reason"], ["stage", "reason_code", "rejected", "last_seen"], order_by="rejected")),
    ]


# rows of (chart index, width); widths add up to 12
LAYOUT = [[(0, 8), (1, 4)], [(2, 6), (3, 6)], [(4, 6), (5, 6)], [(6, 12)], [(7, 12)], [(8, 6), (9, 6)]]


def position_json(chart_ids, names):
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "EventGuard"}}}
    rows = [["MARKDOWN-header"]] + [[f"CHART-{i}" for i, _ in row] for row in LAYOUT]
    widths = {f"CHART-{i}": w for row in LAYOUT for i, w in row}
    for r, children in enumerate(rows):
        rid = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(rid)
        pos[rid] = {"type": "ROW", "id": rid, "children": children, "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for c in children:
            parents = ["ROOT_ID", "GRID_ID", rid]
            if c == "MARKDOWN-header":
                pos[c] = {"type": "MARKDOWN", "id": c, "children": [], "parents": parents,
                          "meta": {"width": 12, "height": 18, "code": HEADER_MD}}
            else:
                i = int(c.split("-")[1])
                pos[c] = {"type": "CHART", "id": c, "children": [], "parents": parents,
                          "meta": {"chartId": chart_ids[i], "width": widths[c],
                                   "height": 16 if c == "CHART-7" else 50,
                                   "sliceName": names[i], "sliceNameOverride": names[i][len(PREFIX):]}}
    return pos


def main() -> int:
    api = Api()
    api.wait_ready()
    api.login()

    # database connection (read-only role), updated if it already exists
    uri = os.environ["BI_READER_URI"]
    db = next((d for d in api.list("database") if d["database_name"] == DB_NAME), None)
    payload = {"database_name": DB_NAME, "sqlalchemy_uri": uri, "expose_in_sqllab": False,
               "allow_dml": False, "allow_run_async": False}
    if db:
        api.call("PUT", f"database/{db['id']}", json=payload)
        db_id = db["id"]
    else:
        db_id = api.call("POST", "database/", json=payload)["id"]

    # datasets on the serving views
    existing = {(d["table_name"], (d.get("database") or {}).get("id")): d["id"] for d in api.list("dataset")}
    ds = {}
    for view in DATASETS:
        ds_id = existing.get((view, db_id))
        if ds_id is None:
            ds_id = api.call("POST", "dataset/", json={"database": db_id, "schema": "public", "table_name": view})["id"]
        api.call("PUT", f"dataset/{ds_id}/refresh")
        ds[view] = ds_id

    # drop the previous dashboard and charts, then rebuild from this file
    for d in api.list("dashboard"):
        if d.get("slug") == SLUG:
            api.call("DELETE", f"dashboard/{d['id']}")
    for c in api.list("chart"):
        if c["slice_name"].startswith(PREFIX):
            api.call("DELETE", f"chart/{c['id']}")

    dash_id = api.call("POST", "dashboard/", json={
        "dashboard_title": "EventGuard · Crowd operations (SIMULATED DATA)", "slug": SLUG, "published": True,
        "json_metadata": json.dumps({"refresh_frequency": 10, "timed_refresh_immune_slices": [],
                                     "color_scheme": "supersetColors", "cross_filters_enabled": False}),
    })["id"]

    specs = chart_specs(ds)
    chart_ids, names = [], []
    for name, fd in specs:
        cid = api.call("POST", "chart/", json={
            "slice_name": PREFIX + name, "viz_type": fd["viz_type"],
            "datasource_id": int(fd["datasource"].split("__")[0]), "datasource_type": "table",
            "params": json.dumps(fd), "dashboards": [dash_id]})["id"]
        chart_ids.append(cid)
        names.append(PREFIX + name)

    api.call("PUT", f"dashboard/{dash_id}", json={"position_json": json.dumps(position_json(chart_ids, names))})
    log("dashboard ready", url=f"/superset/dashboard/{SLUG}/", charts=len(chart_ids), datasets=len(ds))
    return 0


if __name__ == "__main__":
    sys.exit(main())
