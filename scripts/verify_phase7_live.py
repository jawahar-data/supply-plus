"""Verify Phase 7 Streamlit container health, startup time, read-only DB role, metrics, and AppTest."""

from __future__ import annotations

import os
import subprocess
import sys
import time
import urllib.request

APP_DIR = "/app"


def main() -> int:
    # 1. Measure clean restart -> healthy time
    t0 = time.monotonic()
    subprocess.run(["docker", "restart", "supplypulse-streamlit"], check=True, stdout=subprocess.DEVNULL)
    healthy = False
    for _ in range(60):
        try:
            body = urllib.request.urlopen("http://127.0.0.1:8501/_stcore/health", timeout=2).read()
            if body.strip() == b"ok":
                healthy = True
                break
        except Exception:
            pass
        time.sleep(0.25)
    elapsed_s = round(time.monotonic() - t0, 2)
    assert healthy, "Streamlit did not become healthy within 15s"
    print(f"[PASS] Streamlit healthy at http://127.0.0.1:8501/_stcore/health (restart->ok: {elapsed_s}s)")

    # 2. Run read-only role, metric parity, empty/disconnect, and AppTest across ALL 5 pages inside container
    probe = r"""
import os, sys, psycopg2
sys.path.insert(0, '/app')
from streamlit.testing.v1 import AppTest
from components.db import (
    get_db_dsn, load_disruption_risk, load_shipments, load_inventory,
    load_warehouse_events, load_latest_weather, load_pipeline_runs,
    load_dq_runs, load_latest_dq_details, load_data_freshness,
    load_dlq_summary, run_readonly_query,
)

# A. Read-only enforcement
with psycopg2.connect(get_db_dsn()) as conn:
    with conn.cursor() as cur:
        try:
            cur.execute("INSERT INTO ops.pipeline_runs (run_id, layer, status) VALUES ('ro-fail', 'test', 'failed');")
            raise AssertionError("INSERT unexpectedly succeeded!")
        except (psycopg2.errors.ReadOnlySqlTransaction, psycopg2.errors.InsufficientPrivilege):
            conn.rollback()
            print("[PASS] supplypulse_reader rejected INSERT (strictly read-only)")

# B. Metric parity & visibility of escalation / retries / blocking DQ failure
risk = load_disruption_risk.__wrapped__('ALL')
assert risk.ok and not risk.empty
with psycopg2.connect(get_db_dsn()) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE critical_supplier_escalation) FROM gold.fact_disruption_risk;")
        pg_total, pg_esc = cur.fetchone()
assert len(risk.df) == pg_total
assert int(risk.df['critical_supplier_escalation'].sum()) == pg_esc and pg_esc >= 1
tyo = risk.df[(risk.df['location_id']=='HUB-TYO') & (risk.df['scenario']=='supplier_halt')].iloc[0]
assert bool(tyo['critical_supplier_escalation']) and tyo['operational_priority']=='HIGH' and tyo['risk_category']=='LOW'
print(f"[PASS] Gold metrics match PG 1:1 (rows={pg_total}, escalations={pg_esc}, HUB-TYO preserved LOW / escalated HIGH)")

runs = load_pipeline_runs.__wrapped__(200)
assert runs.ok and runs.df['notes'].fillna('').str.contains('up_for_retry').any()
dq = load_dq_runs.__wrapped__(20)
assert dq.ok and (dq.df['overall_status']=='failed').any()
print(f"[PASS] Retry history & blocking DQ failures visible (runs={len(runs.df)}, dq_runs={len(dq.df)})")

for name, res in [
    ('shipments', load_shipments.__wrapped__('ALL')),
    ('inventory', load_inventory.__wrapped__('ALL')),
    ('warehouse_events', load_warehouse_events.__wrapped__('ALL')),
    ('latest_weather', load_latest_weather.__wrapped__()),
    ('latest_dq_details', load_latest_dq_details.__wrapped__()),
    ('data_freshness', load_data_freshness.__wrapped__()),
    ('dlq_summary', load_dlq_summary.__wrapped__()),
]:
    assert res.ok and not res.empty, f"{name} failed or empty: {res.error}"
print("[PASS] All 7 secondary dashboard queries returned live data")

# C. Empty data & DB disconnection graceful handling
empty = load_disruption_risk.__wrapped__('nonexistent_scenario')
assert empty.ok and empty.empty
orig_port = os.environ.get('POSTGRES_PORT')
os.environ['POSTGRES_PORT'] = '54399'
bad = run_readonly_query('SELECT 1;')
assert not bad.ok and bad.error and bad.df.empty
if orig_port is not None:
    os.environ['POSTGRES_PORT'] = orig_port
print("[PASS] Empty result and disconnected DB handled gracefully without crashes")

# D. Headless AppTest render of all 5 multipage views
pages = [
    '/app/Home.py',
    '/app/pages/1_India_APAC_Risk_Map.py',
    '/app/pages/2_Shipment_Inventory_Intelligence.py',
    '/app/pages/3_Pipeline_Health_Data_Quality.py',
    '/app/pages/4_Risk_Explainability.py',
]
for p in pages:
    at = AppTest.from_file(p, default_timeout=25)
    at.run()
    assert not at.exception, f"{p} raised exception: {at.exception}"
    print(f"[PASS] AppTest rendered {p} cleanly (0 exceptions)")
"""
    res = subprocess.run(
        ["docker", "exec", "supplypulse-streamlit", "python", "-c", probe],
        capture_output=True,
        text=True,
        check=False,
    )
    print(res.stdout)
    if res.returncode != 0:
        print(res.stderr, file=sys.stderr)
        return res.returncode

    # 3. Live docker stats after rendering all 5 pages
    stats = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"],
        capture_output=True,
        text=True,
        check=True,
    )
    print("=== Live Container Resource Snapshot (All 5 Always-On Services) ===")
    print(stats.stdout.strip())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
