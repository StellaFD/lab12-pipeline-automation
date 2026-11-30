"""Record real Lab 12 executions and query results without hiding failures."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "evidence"
OUT.mkdir(exist_ok=True)
os.chdir(ROOT)


def run(label: str, command: list[str], expected: int = 0) -> dict:
    started = datetime.now(timezone.utc).isoformat()
    target = OUT / f"{label}.log"
    print(f"RUN {label}: {' '.join(command)}", flush=True)
    with target.open("w") as log:
        log.write(f"UTC {started}\n$ {' '.join(command)}\n")
        log.flush()
        process = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
        log.write(f"\nEXIT_CODE={process.returncode}\n")
    print(f"END {label}: exit={process.returncode}; log={target.name}", flush=True)
    result = {"label": label, "command": command, "started_utc": started,
              "exit_code": process.returncode, "expected_exit_code": expected}
    if (expected == 0 and process.returncode != 0) or (expected != 0 and process.returncode == 0):
        print(target.read_text()[-12000:], flush=True)
        raise RuntimeError(f"Unexpected exit code in {label}: {process.returncode}")
    return result


def query(con, sql: str) -> list[dict]:
    cursor = con.execute(sql)
    names = [col[0] for col in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def warehouse(label: str) -> dict:
    import duckdb
    with duckdb.connect(str(ROOT / "warehouse/retail.duckdb"), read_only=True) as con:
        tables = query(con, "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema IN ('raw','staging','dw') ORDER BY 1,2")
        result = {"tables": tables, "counts": {}}
        for table in tables:
            name = f"{table['table_schema']}.{table['table_name']}"
            result["counts"][name] = con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
        result["monthly_revenue"] = query(con, "SELECT d.ym, sum(f.total_amount) revenue FROM dw.fact_sales f JOIN dw.dim_date d ON f.date_key=d.date_key GROUP BY d.ym ORDER BY d.ym")
        result["negative_quantity"] = query(con, "SELECT order_id, quantity, order_date FROM raw.sales WHERE try_cast(trim(quantity) AS integer)<0")
        result["duplicate_order_ids"] = query(con, "SELECT trim(order_id) order_id, count(*) copies FROM raw.sales GROUP BY 1 HAVING count(*)>1")
        result["invalid_staged_dates"] = query(con, "SELECT order_id, order_date, quantity FROM staging.stg_sales WHERE order_date IS NULL")
        result["orphan_customers_in_fact"] = query(con, "SELECT f.order_id, f.customer_id FROM dw.fact_sales f LEFT JOIN dw.dim_customer c USING(customer_id) WHERE c.customer_id IS NULL")
        for table in tables:
            if table["table_schema"] == "dw" and table["table_name"].startswith("mart_"):
                name = table["table_name"]
                result[name] = query(con, f"SELECT * FROM dw.{name}")
    (OUT / f"{label}.json").write_text(json.dumps(result, indent=2, default=str))
    print(f"SNAPSHOT {label}: counts={result['counts']}", flush=True)
    return result


def airflow_state(label: str) -> None:
    path = ROOT / ".airflow/airflow.db"
    if not path.exists():
        return
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as con:
        con.row_factory = sqlite3.Row
        result = {}
        for table in ["dag_run", "task_instance", "xcom"]:
            try:
                rows = con.execute(f"SELECT * FROM {table} ORDER BY rowid DESC LIMIT 100").fetchall()
                result[table] = [dict(row) for row in rows]
            except sqlite3.Error as exc:
                result[table] = {"error": str(exc)}
    (OUT / f"{label}_airflow.json").write_text(json.dumps(result, indent=2, default=str))


def main(phase: str) -> None:
    results = []
    if phase == "manual":
        for label, args in [("a_help", ["make", "help"]), ("b_el", ["make", "el"]),
                            ("b_raw_tables", ["make", "tables"]), ("b_transform", ["make", "transform"]),
                            ("b_all_tables", ["make", "tables"]), ("b_test", ["make", "test"])]:
            results.append(run(label, args))
        warehouse("b_baseline")
    elif phase == "dag":
        results.append(run("c_dag", ["make", "run-dag"]))
        warehouse("c_baseline")
        airflow_state("c_baseline")
    elif phase == "scenarios":
        results.append(run("d_new_day", ["make", "new-day"]))
        results.append(run("d_july_dag", ["make", "run-dag"]))
        warehouse("d_july")
        airflow_state("d_july")
        results.append(run("d_break", ["make", "break"]))
        try:
            results.append(run("d_bad_dag", ["make", "run-dag"], expected=1))
            warehouse("d_bad")
            airflow_state("d_bad")
        finally:
            results.append(run("d_fix", ["make", "fix"]))
        results.append(run("d_recovered_dag", ["make", "run-dag"]))
        warehouse("d_recovered")
        airflow_state("d_recovered")
    elif phase == "final":
        results.append(run("e_transform_test", ["make", "transform", "test"]))
        results.append(run("e_dag", ["make", "run-dag"]))
        warehouse("e_final")
        airflow_state("e_final")
        export = ROOT / "data/export/monthly_revenue.csv"
        if not export.exists():
            raise AssertionError("Export task did not create monthly_revenue.csv")
        import duckdb
        with duckdb.connect(str(ROOT / "warehouse/retail.duckdb"), read_only=True) as con:
            export_rows = con.execute("SELECT count(*) FROM read_csv_auto(?)", [str(export)]).fetchone()[0]
            mart_rows = con.execute("SELECT count(*) FROM dw.mart_monthly_revenue").fetchone()[0]
            assert export_rows == mart_rows, (export_rows, mart_rows)
            assert con.execute("SELECT count(*) FROM (SELECT category,count(*) n FROM dw.mart_top5_products_per_category GROUP BY category HAVING n>5)").fetchone()[0] == 0
            assert con.execute("SELECT count(*) FROM dw.mart_revenue_growth WHERE previous_month_revenue IS NULL AND revenue_growth_pct IS NOT NULL").fetchone()[0] == 0
            total = con.execute("SELECT sum(total_amount) FROM dw.fact_sales").fetchone()[0]
            assert con.execute("SELECT sum(revenue) FROM dw.mart_sales_region_month").fetchone()[0] == total
            assert con.execute("SELECT sum(total_spending) FROM dw.mart_top_customers").fetchone()[0] == total
        (OUT / "e_assertions.json").write_text(json.dumps({"export_rows": export_rows, "mart_rows": mart_rows, "revenue_totals_match": True, "top5_max_per_category": 5, "first_month_growth_is_null": True}, indent=2))
    else:
        raise ValueError(phase)
    (OUT / f"{phase}_commands.json").write_text(json.dumps(results, indent=2))
    print(f"PHASE {phase}: PASS", flush=True)


if __name__ == "__main__":
    main(sys.argv[1])
