"""Consistency checks for the Power BI project in powerbi/.

Power BI Desktop only reports a broken field reference when someone opens the
report, so these tests catch it in CI instead: every field a visual uses must
exist in the semantic model, every model column must exist in its Parquet file,
and the data source must not point at someone's local disk.
"""

from __future__ import annotations

import json
import pathlib
import re
from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1] / "powerbi"
MODEL = ROOT / "GDELT.SemanticModel" / "definition"
VISUALS = ROOT / "GDELT.Report" / "definition" / "pages"
DATA = ROOT / "sample-data"


def _name(raw: str) -> str:
    raw = raw.strip()
    return raw[1:-1].replace("''", "'") if raw.startswith("'") else raw


def _parse_tables() -> dict[str, dict[str, Any]]:
    tables: dict[str, dict[str, Any]] = {}
    for path in sorted((MODEL / "tables").glob("*.tmdl")):
        text = path.read_text(encoding="utf-8")
        table = _name(re.search(r"^table (.+)$", text, re.M).group(1))  # type: ignore[union-attr]
        columns = {_name(m) for m in re.findall(r"^\tcolumn (.+)$", text, re.M)}
        measures = {_name(m) for m in re.findall(r"^\tmeasure ('[^']+'|\S+) =", text, re.M)}
        sources = set(re.findall(r"^\t\tsourceColumn: (.+)$", text, re.M))
        files = re.findall(r'RelativePath = "([^"]+)"', text)
        tables[table] = {
            "columns": columns,
            "measures": measures,
            "sources": sources,
            "files": files,
        }
    return tables


TABLES = _parse_tables()


def _field_refs(node: Any) -> Iterator[tuple[str, str, str]]:
    """Yield (kind, entity, property) for every model field a visual references."""
    if isinstance(node, dict):
        for kind in ("Column", "Measure"):
            ref = node.get(kind)
            if isinstance(ref, dict) and "Property" in ref:
                entity = ref.get("Expression", {}).get("SourceRef", {}).get("Entity")
                # Filter conditions refer to an alias ("Source") declared in the
                # filter's From list; the filter's own "field" covers that column.
                if entity:
                    yield kind, entity, ref["Property"]
        for value in node.values():
            yield from _field_refs(value)
    elif isinstance(node, list):
        for item in node:
            yield from _field_refs(item)


def test_model_has_the_star_schema() -> None:
    assert set(TABLES) == {"Events", "Date", "Actor", "Location", "Event Type", "Quad Class"}
    assert "Events" in TABLES["Events"]["measures"]


@pytest.mark.parametrize(
    "visual", sorted(VISUALS.rglob("visual.json")), ids=lambda p: p.parent.name
)
def test_visual_fields_exist_in_model(visual: pathlib.Path) -> None:
    refs = list(_field_refs(json.loads(visual.read_text(encoding="utf-8"))))
    for kind, entity, prop in refs:
        assert entity in TABLES, f"{visual.parent.name}: unknown table {entity}"
        bucket = "columns" if kind == "Column" else "measures"
        assert prop in TABLES[entity][bucket], (
            f"{visual.parent.name}: {entity}[{prop}] is not a {kind}"
        )


def test_relationships_use_existing_columns() -> None:
    text = (MODEL / "relationships.tmdl").read_text(encoding="utf-8")
    ends = re.findall(r"^\t(?:from|to)Column: (.+)$", text, re.M)
    assert len(ends) == 12
    for end in ends:
        table, column = re.fullmatch(r"('[^']+'|[^.]+)\.(.+)", end).groups()  # type: ignore[union-attr]
        assert _name(column) in TABLES[_name(table)]["columns"], end


@pytest.mark.parametrize("table", [t for t in TABLES if TABLES[t]["files"]])
def test_model_columns_exist_in_parquet(table: str) -> None:
    (file,) = TABLES[table]["files"]
    path = DATA / file
    assert path.exists(), f"{file} is missing; run scripts/export_powerbi_data.py"
    described = duckdb.sql(f"describe select * from read_parquet('{path.as_posix()}')").fetchall()
    parquet_columns = {row[0] for row in described}
    missing = TABLES[table]["sources"] - parquet_columns
    assert not missing, f"{table}: {sorted(missing)} not in {file}"


def test_data_folder_is_not_a_local_path() -> None:
    text = (MODEL / "expressions.tmdl").read_text(encoding="utf-8")
    value = re.search(r'^expression DataFolder = "([^"]+)"', text, re.M).group(1)  # type: ignore[union-attr]
    assert value.startswith("https://"), value
    assert value.endswith("/powerbi/sample-data/")
