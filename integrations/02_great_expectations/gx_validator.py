import argparse
import sys
from pathlib import Path

import great_expectations as gx
import pandas as pd

INTEGRATIONS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(INTEGRATIONS_DIR))

from fabric_client import (
    AIR_QUALITY_COLUMNS,
    HOURLY_TAXI_COLUMNS,
    TAXI_COLUMNS,
    fetch_all_gold_facts,
)

DISCORD_MAX_LEN = 1900

TABLE_SPECS = {
    "FactTaxiDaily": {
        "columns": TAXI_COLUMNS,
        "float_cols": ["total_distance_mi", "total_revenue_usd", "total_revenue_eur"],
    },
    "FactTaxiHourly": {
        "columns": HOURLY_TAXI_COLUMNS,
        "float_cols": ["total_duration_min", "total_amount_usd"],
    },
    "FactAirQualityDaily": {
        "columns": AIR_QUALITY_COLUMNS,
        "float_cols": ["avg_value", "percent_coverage"],
    },
}


def get_rules(table_name: str) -> list:
    if table_name == "FactTaxiDaily":
        return [
            gx.expectations.ExpectTableRowCountToBeBetween(min_value=1, max_value=5000),
            gx.expectations.ExpectColumnValuesToNotBeNull(column="trip_date"),
            gx.expectations.ExpectColumnValuesToBeUnique(column="trip_date"),
            gx.expectations.ExpectColumnValuesToBeBetween(column="total_trips", min_value=1),
            gx.expectations.ExpectColumnValuesToBeBetween(column="total_distance_mi", min_value=0),
            gx.expectations.ExpectColumnValuesToBeBetween(column="total_revenue_usd", min_value=0),
        ]
    if table_name == "FactTaxiHourly":
        return [
            gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
            gx.expectations.ExpectColumnValuesToNotBeNull(column="date_key"),
            gx.expectations.ExpectColumnValuesToBeBetween(column="hour_key", min_value=0, max_value=23),
            gx.expectations.ExpectColumnValuesToBeBetween(column="trip_count", min_value=1),
        ]
    return [
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="aq_date"),
        gx.expectations.ExpectColumnValuesToBeBetween(column="observed_count", min_value=1),
        gx.expectations.ExpectColumnValuesToBeBetween(column="percent_coverage", min_value=0, max_value=100),
    ]


def rows_to_dataframe(rows: list[tuple], columns: list[str], float_cols: list[str]) -> pd.DataFrame:
    df = pd.DataFrame.from_records(rows, columns=columns)
    for col in float_cols:
        df[col] = df[col].astype(float)
    return df


def inject_dirty_data(df: pd.DataFrame) -> pd.DataFrame:
    """Mutate an in-memory copy to test failure alerts without touching Fabric."""
    dirty = df.copy()
    if dirty.empty:
        return dirty
    dirty.loc[0, "total_revenue_usd"] = -999.0
    if len(dirty) > 1:
        dirty.loc[1, "trip_date"] = None
    return dirty


def validate_table(context, ds, name: str, df: pd.DataFrame, rules: list):
    """Run a Great Expectations suite against a single DataFrame."""
    suite = context.suites.add(gx.ExpectationSuite(name=f"suite_{name.lower()}"))
    for rule in rules:
        suite.add_expectation(rule)
    batch_def = ds.add_dataframe_asset(name).add_batch_definition_whole_dataframe("df")
    val_def = context.validation_definitions.add(
        gx.ValidationDefinition(name=f"val_{name.lower()}", data=batch_def, suite=suite)
    )
    return val_def.run(batch_parameters={"dataframe": df})


def format_rule_line(item) -> str:
    cfg = item.expectation_config
    col = cfg.kwargs.get("column", "table")
    lo, hi = cfg.kwargs.get("min_value"), cfg.kwargs.get("max_value")
    bounds = ""
    if lo is not None and hi is not None:
        bounds = f", {lo}..{hi}"
    elif lo is not None:
        bounds = f", >={lo}"
    elif hi is not None:
        bounds = f", <={hi}"
    if item.success:
        return f"  ✅ `{cfg.type}` (`{col}{bounds}`)"
    bad = item.result.get("partial_unexpected_list", [])[:3]
    return f"  ❌ `{cfg.type}` (`{col}{bounds}`, unexpected: {bad})"


def format_gx_report(table_results: list[tuple[str, object, int]], inject_failure: bool) -> str:
    all_ok = all(res.success for _, res, _ in table_results)
    passed = sum(res.statistics["successful_expectations"] for _, res, _ in table_results)
    total = sum(res.statistics["evaluated_expectations"] for _, res, _ in table_results)
    pct = (passed / total * 100.0) if total else 0.0
    status = "PASSED ✅" if all_ok else "FAILED ❌"
    mode = "Simulated Dirty Sample" if inject_failure else "Live Fabric warehouse_gold"
    lines = [
        f"**Great Expectations Report - {status}**",
        f"Source: `{mode}` | Checks: `{passed}/{total}` (`{pct:.1f}%`)",
    ]
    for name, res, row_count in table_results:
        s = res.statistics
        lines.append(f"\n**{name}** (`{row_count}` rows, `{s['successful_expectations']}/{s['evaluated_expectations']}`):")
        for item in res.results:
            lines.append(format_rule_line(item))
    text = "\n".join(lines)
    if len(text) > DISCORD_MAX_LEN:
        return text[: DISCORD_MAX_LEN - 3] + "..."
    return text


def run_validation(
    start: str = "2025-01-01",
    end: str = "2025-01-09",
    inject_failure: bool = False,
) -> str:
    raw_tables = fetch_all_gold_facts(start, end)
    ctx = gx.get_context(mode="ephemeral")
    ds = ctx.data_sources.add_pandas("fabric_pandas")
    table_results = []
    for name, spec in TABLE_SPECS.items():
        df = rows_to_dataframe(raw_tables[name], spec["columns"], spec["float_cols"])
        if inject_failure and name == "FactTaxiDaily":
            df = inject_dirty_data(df)
        res = validate_table(ctx, ds, name, df, get_rules(name))
        table_results.append((name, res, len(df)))
    return format_gx_report(table_results, inject_failure)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default="2025-01-01")
    parser.add_argument("--end", default="2025-01-09")
    parser.add_argument("--fail", action="store_true")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    print(run_validation(args.start, args.end, args.fail))
