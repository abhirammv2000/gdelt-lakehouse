"""Export the gold star schema to Parquet for the Power BI model.

    python scripts/export_powerbi_data.py

Reads gold.duckdb (built by `make dbt-build`) and writes one Parquet file per
table to powerbi/sample-data/. The Power BI semantic model in powerbi/ loads
these files, so the report opens without the Docker stack running.

Only the columns the model uses are exported. source_url is left out because
it is most of the file size and the report does not show it.
"""

from __future__ import annotations

import pathlib

import duckdb

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / "powerbi" / "sample-data"

TABLES = {
    "dim_date": """
        select date_key, full_date, year, quarter, month, month_name,
               day_of_week, day_name, is_weekend
        from main_marts.dim_date
    """,
    "dim_actor": """
        select actor_key, actor_code, actor_name, country_code, type_code
        from main_marts.dim_actor
        where is_current
    """,
    "dim_geography": """
        select geo_key, geo_type_name, geo_fullname, country_code, latitude, longitude
        from main_marts.dim_geography
    """,
    "dim_cameo_event": """
        select cameo_key, event_code, event_root_code, root_description
        from main_marts.dim_cameo_event
    """,
    # date_added is TIMESTAMPTZ in DuckDB. Power BI has no time zone type, so it
    # is written as a plain UTC timestamp.
    "fact_events": """
        select event_key, date_key, actor1_key, actor2_key, action_geo_key, cameo_key,
               quad_class, is_root_event, goldstein_scale, num_mentions, num_sources,
               num_articles, avg_tone,
               timezone('UTC', date_added) as date_added_utc
        from main_marts.fact_events
    """,
}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(ROOT / "gold.duckdb"), read_only=True)
    for name, query in TABLES.items():
        path = OUT / f"{name}.parquet"
        con.execute(f"copy ({query}) to '{path.as_posix()}' (format parquet, compression zstd)")
        rows = con.execute(f"select count(*) from read_parquet('{path.as_posix()}')").fetchone()[0]
        print(f"{name}: {rows:,} rows, {path.stat().st_size / 1024:.0f} KB")


if __name__ == "__main__":
    main()
