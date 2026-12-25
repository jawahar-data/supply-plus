"""Great Expectations 1.x runner for SupplyPulse Bronze & Silver data quality gates.

Executes:
  - 7 Great Expectations suites (with explicit blocking vs warning severity)
  - 10 SQL invariant checks (future timestamps, ETA consistency, composite PK, inventory math)
  - Builds GX Data Docs (`quality/great_expectations/uncommitted/data_docs/local_site/index.html`)
  - Persists full historical results to `ops.dq_runs` and `ops.dq_validation_results`

Exit codes:
  0 -> passed OR passed_with_warnings (all blocking expectations succeeded)
  1 -> failed (one or more blocking expectations failed)
"""

from __future__ import annotations

import argparse
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import great_expectations as gx
import psycopg2
from psycopg2.extras import execute_values

from ingestion.common import REPO_ROOT, setup_logger, to_utc_iso, utc_now
from quality.suites import SuiteSpec, get_suite_specs
from quality.temporal_checks import run_sql_invariants

GX_PROJECT_DIR = REPO_ROOT / "quality" / "great_expectations"


def _pg_env() -> dict[str, str]:
    return {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": os.environ.get("POSTGRES_PORT", "5432"),
        "db": os.environ.get("POSTGRES_DB", "supplypulse"),
        "user": os.environ.get("POSTGRES_USER", "supplypulse"),
        "password": os.environ.get("POSTGRES_PASSWORD", "change_me_local_dev_only"),
    }


def _sqlalchemy_url() -> str:
    p = _pg_env()
    return f"postgresql+psycopg2://{p['user']}:{p['password']}@{p['host']}:{p['port']}/{p['db']}"


def _psycopg_dsn() -> str:
    p = _pg_env()
    return f"host={p['host']} port={p['port']} dbname={p['db']} user={p['user']} password={p['password']}"


def _extract_severity(expectation_cfg: dict[str, Any]) -> str:
    meta = expectation_cfg.get("meta") or {}
    sev = meta.get("severity", "blocking")
    return sev if sev in {"blocking", "warning"} else "blocking"


def _persist_results(
    conn: Any,
    *,
    dq_run_id: str,
    bronze_schema: str,
    silver_schema: str,
    started_at: str,
    ended_at: str,
    overall_status: str,
    results: list[dict[str, Any]],
    data_docs_path: str | None,
    notes: str,
) -> None:
    total = len(results)
    passed = sum(1 for r in results if r["success"])
    blocking_failed = sum(1 for r in results if not r["success"] and r["severity"] == "blocking")
    warnings_failed = sum(1 for r in results if not r["success"] and r["severity"] == "warning")

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.dq_runs (
                dq_run_id, bronze_schema, silver_schema, started_at, ended_at,
                overall_status, total_checks, passed_checks, blocking_failed,
                warnings_failed, data_docs_path, notes
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                dq_run_id,
                bronze_schema,
                silver_schema,
                started_at,
                ended_at,
                overall_status,
                total,
                passed,
                blocking_failed,
                warnings_failed,
                data_docs_path,
                notes,
            ),
        )
        rows = [
            (
                dq_run_id,
                r["suite_name"],
                r["layer"],
                r["table_name"],
                r["check_engine"],
                r["expectation_type"],
                r["column_name"],
                r["severity"],
                r["success"],
                r["observed_value"],
                r["unexpected_count"],
                r["details"],
            )
            for r in results
        ]
        execute_values(
            cur,
            """
            INSERT INTO ops.dq_validation_results (
                dq_run_id, suite_name, layer, table_name, check_engine,
                expectation_type, column_name, severity, success,
                observed_value, unexpected_count, details
            ) VALUES %s
            """,
            rows,
            page_size=200,
        )


def _table_row_count(conn: Any, schema: str, table: str) -> int:
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {schema}.{table};")
        return int(cur.fetchone()[0])


def run_quality_gates(
    *,
    bronze_schema: str = "bronze",
    silver_schema: str = "silver",
    persist: bool = True,
    build_docs: bool = True,
    specs: list[SuiteSpec] | None = None,
) -> dict[str, Any]:
    logger = setup_logger("gx_runner")
    dq_run_id = f"dq-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    started_at = to_utc_iso(utc_now())
    GX_PROJECT_DIR.mkdir(parents=True, exist_ok=True)

    context = gx.get_context(mode="file", project_root_dir=str(GX_PROJECT_DIR))
    ds_name = f"supplypulse_pg_{bronze_schema}_{silver_schema}"
    datasource = context.data_sources.add_or_update_postgres(
        name=ds_name,
        connection_string=_sqlalchemy_url(),
    )

    selected_specs = specs or get_suite_specs()
    all_results: list[dict[str, Any]] = []
    validation_definitions: list[Any] = []

    with psycopg2.connect(_psycopg_dsn()) as conn:
        for spec in selected_specs:
            target_schema = bronze_schema if spec.layer == "bronze" else silver_schema
            row_count = _table_row_count(conn, target_schema, spec.table_name)

            # Handle legitimately empty optional tables (e.g., weather_alerts in calm weather)
            if row_count == 0 and spec.allow_empty:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema = %s AND table_name = %s;",
                        (target_schema, spec.table_name),
                    )
                    cols = {r[0] for r in cur.fetchall()}
                required_alert_cols = {
                    "event_id",
                    "alert_id",
                    "data_origin",
                    "location_id",
                    "event_type",
                    "severity",
                    "effective_at",
                    "expires_at",
                    "ingested_at",
                }
                missing = sorted(required_alert_cols - cols)
                all_results.append(
                    {
                        "suite_name": spec.suite_name,
                        "layer": spec.layer,
                        "table_name": spec.table_name,
                        "check_engine": "great_expectations",
                        "expectation_type": "expect_table_schema_when_empty",
                        "column_name": None,
                        "severity": "blocking",
                        "success": len(missing) == 0,
                        "observed_value": f"missing={missing}" if missing else "schema_ok",
                        "unexpected_count": len(missing),
                        "details": "Schema verified while table has 0 rows.",
                    }
                )
                all_results.append(
                    {
                        "suite_name": spec.suite_name,
                        "layer": spec.layer,
                        "table_name": spec.table_name,
                        "check_engine": "great_expectations",
                        "expectation_type": "expect_table_row_count_to_be_between",
                        "column_name": None,
                        "severity": "warning",
                        "success": False,
                        "observed_value": "0",
                        "unexpected_count": 0,
                        "details": "Non-blocking: calm real weather produces 0 weather_alerts.",
                    }
                )
                continue

            asset_name = f"{target_schema}_{spec.table_name}"
            try:
                asset = datasource.get_asset(asset_name)
            except LookupError:
                asset = datasource.add_table_asset(
                    name=asset_name,
                    table_name=spec.table_name,
                    schema_name=target_schema,
                )
            bdef_name = f"{asset_name}_whole_table"
            try:
                batch_def = asset.get_batch_definition(bdef_name)
            except KeyError:
                batch_def = asset.add_batch_definition_whole_table(bdef_name)

            suite = gx.ExpectationSuite(name=spec.suite_name)
            spec.builder(suite)
            suite = context.suites.add_or_update(suite)

            vdef = gx.ValidationDefinition(
                name=f"vdef_{spec.suite_name}_{target_schema}",
                data=batch_def,
                suite=suite,
            )
            vdef = context.validation_definitions.add_or_update(vdef)
            validation_definitions.append((spec, vdef))

        # Run GX Checkpoint (with optional Data Docs build)
        actions = [gx.checkpoint.UpdateDataDocsAction(name="update_data_docs")] if build_docs else []
        if validation_definitions:
            checkpoint = gx.Checkpoint(
                name=f"checkpoint_{bronze_schema}_{silver_schema}",
                validation_definitions=[vd for _, vd in validation_definitions],
                actions=actions,
                result_format={"result_format": "SUMMARY"},
            )
            checkpoint = context.checkpoints.add_or_update(checkpoint)
            cp_result = checkpoint.run()

            spec_by_vdef = {vd.name: spec for spec, vd in validation_definitions}
            for run_res in cp_result.run_results.values():
                vdef_name = run_res.suite_name
                matched_spec = next(
                    (s for s in selected_specs if s.suite_name == vdef_name),
                    None,
                )
                suite_name = matched_spec.suite_name if matched_spec else vdef_name
                layer = matched_spec.layer if matched_spec else "silver"
                table_name = matched_spec.table_name if matched_spec else "unknown"

                for er in run_res.results:
                    cfg = er.expectation_config.to_json_dict()
                    severity = _extract_severity(cfg)
                    kwargs = cfg.get("kwargs") or {}
                    res_dict = er.result or {}
                    observed = res_dict.get("observed_value")
                    unexpected_cnt = res_dict.get("unexpected_count")
                    note = (cfg.get("meta") or {}).get("note", "")
                    all_results.append(
                        {
                            "suite_name": suite_name,
                            "layer": layer,
                            "table_name": table_name,
                            "check_engine": "great_expectations",
                            "expectation_type": cfg.get("type", "unknown"),
                            "column_name": kwargs.get("column"),
                            "severity": severity,
                            "success": bool(er.success),
                            "observed_value": None if observed is None else str(observed)[:200],
                            "unexpected_count": int(unexpected_cnt) if unexpected_cnt is not None else None,
                            "details": note or None,
                        }
                    )

        # SQL temporal, composite-PK, ETA & inventory arithmetic invariants
        all_results.extend(run_sql_invariants(conn, bronze_schema, silver_schema))

        data_docs_path = (
            str(GX_PROJECT_DIR / "gx" / "uncommitted" / "data_docs" / "local_site" / "index.html")
            if build_docs
            else None
        )
        if build_docs:
            context.build_data_docs()

        blocking_failed = sum(1 for r in all_results if not r["success"] and r["severity"] == "blocking")
        warnings_failed = sum(1 for r in all_results if not r["success"] and r["severity"] == "warning")
        overall_status = (
            "failed"
            if blocking_failed > 0
            else ("passed_with_warnings" if warnings_failed > 0 else "passed")
        )
        ended_at = to_utc_iso(utc_now())

        if persist:
            _persist_results(
                conn,
                dq_run_id=dq_run_id,
                bronze_schema=bronze_schema,
                silver_schema=silver_schema,
                started_at=started_at,
                ended_at=ended_at,
                overall_status=overall_status,
                results=all_results,
                data_docs_path=data_docs_path,
                notes=f"suites={len(selected_specs)} gx_version={gx.__version__}",
            )
            conn.commit()

    summary = {
        "dq_run_id": dq_run_id,
        "status": overall_status,
        "total_checks": len(all_results),
        "passed_checks": sum(1 for r in all_results if r["success"]),
        "blocking_failed": blocking_failed,
        "warnings_failed": warnings_failed,
        "data_docs_path": data_docs_path,
        "failures": [r for r in all_results if not r["success"]],
    }
    logger.info(
        "DQ run %s -> %s | total=%d passed=%d blocking_failed=%d warnings_failed=%d",
        dq_run_id,
        overall_status.upper(),
        summary["total_checks"],
        summary["passed_checks"],
        blocking_failed,
        warnings_failed,
    )
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Run SupplyPulse Great Expectations quality gates")
    parser.add_argument("--bronze-schema", default="bronze")
    parser.add_argument("--silver-schema", default="silver")
    parser.add_argument("--no-persist", action="store_true")
    parser.add_argument("--no-data-docs", action="store_true")
    args = parser.parse_args()

    summary = run_quality_gates(
        bronze_schema=args.bronze_schema,
        silver_schema=args.silver_schema,
        persist=not args.no_persist,
        build_docs=not args.no_data_docs,
    )
    if summary["failures"]:
        print("\nNon-passing checks:")
        for f in summary["failures"]:
            tag = f["severity"].upper()
            print(
                f"  [{tag}] {f['layer']}.{f['table_name']} :: {f['expectation_type']} "
                f"(col={f['column_name']}) observed={f['observed_value']} unexpected={f['unexpected_count']}"
            )
    if summary["data_docs_path"]:
        print(f"\nData Docs: {summary['data_docs_path']}")
    return 1 if summary["status"] == "failed" else 0


if __name__ == "__main__":
    raise SystemExit(main())
