"""Deterministic TMDL semantic model generator (including RangeStart/RangeEnd parameters)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl

from src.modeling.specs import DimensionSpec, FactSpec, StarSchemaSpec
from .dax_generator import render_measure_tmdl, tmdl_quote_name
from .relationship_generator import render_relationships_tmdl


def _polars_to_tmdl_type(dtype: pl.DataType) -> str:
    s = str(dtype).lower()
    if any(k in s for k in ("int8", "int16", "int32", "int64", "uint")):
        return "int64"
    if any(k in s for k in ("float", "decimal")):
        return "double"
    if "bool" in s:
        return "boolean"
    if "datetime" in s or "date" in s:
        return "dateTime"
    return "string"


def _power_query_parquet_m(
    parquet_dir: Path,
    incremental_date_col: str | None = None,
    convert_date_iso: bool = False,
    indent: str = "\t\t\t",
) -> list[str]:
    """Generate Power Query M expression reading Parquet directory with RangeStart/RangeEnd filter."""
    # Power Query M text literals treat backslashes literally; only double quotes are doubled.
    folder = str(parquet_dir.resolve()).replace('"', '""')
    lines = [
        f"{indent}let",
        f'{indent}    Folder = Folder.Files("{folder}"),',
        f'{indent}    ParquetFiles = Table.SelectRows(Folder, each [Extension] = ".parquet"),',
        f'{indent}    Tables = Table.AddColumn(ParquetFiles, "Data", each Parquet.Document([Content])),',
        f"{indent}    Combined = Table.Combine(Tables[Data]),",
    ]
    prev_step = "Combined"
    if convert_date_iso:
        # Ensure DATEADD() works natively in Power BI Desktop against a true dateTime column
        lines.append(
            f'{indent}    TypedDate = Table.TransformColumns({prev_step}, {{{{"date_iso", each DateTime.From(_), type datetime}}}}),'
        )
        prev_step = "TypedDate"
    if incremental_date_col:
        lines.append(
            f"{indent}    Filtered = Table.SelectRows({prev_step}, each DateTime.From([{incremental_date_col}]) >= RangeStart and DateTime.From([{incremental_date_col}]) < RangeEnd)"
        )
        prev_step = "Filtered"
    # Remove trailing comma on final step before 'in'
    if lines[-1].endswith(","):
        lines[-1] = lines[-1][:-1]
    lines.append(f"{indent}in")
    lines.append(f"{indent}    {prev_step}")
    return lines


class TMDLGenerator:
    """Compiles a validated StarSchemaSpec + actual warehouse schemas into TMDL files."""

    def generate(
        self,
        spec: StarSchemaSpec,
        *,
        semantic_model_dir: Path,
        table_paths: dict[str, str],
        table_schemas: dict[str, list[tuple[str, pl.DataType]]],
        enable_incremental_refresh: bool = True,
        incremental_rolling_years: int = 3,
        incremental_refresh_days: int = 30,
        range_start: date | None = None,
        range_end: date | None = None,
    ) -> list[Path]:
        defn_dir = semantic_model_dir / "definition"
        tables_dir = defn_dir / "tables"
        tables_dir.mkdir(parents=True, exist_ok=True)
        written: list[Path] = []

        # definition.pbism
        pbism = semantic_model_dir / "definition.pbism"
        pbism.write_text('{\n  "version": "4.0",\n  "settings": {}\n}\n', encoding="utf-8")
        written.append(pbism)

        # database.tmdl
        db_tmdl = defn_dir / "database.tmdl"
        db_tmdl.write_text("database\n\tcompatibilityLevel: 1567\n", encoding="utf-8")
        written.append(db_tmdl)

        # model.tmdl
        table_refs = [f"ref table {tmdl_quote_name(d.name)}" for d in spec.dimensions] + [
            f"ref table {tmdl_quote_name(f.name)}" for f in spec.facts
        ]
        has_inc_fact = enable_incremental_refresh and any(f.incremental_refresh_date_col for f in spec.facts)
        model_lines = [
            "model Model",
            "\tculture: en-US",
            "\tdefaultPowerBIDataSourceVersion: powerBI_V3",
            "\tsourceQueryCulture: en-US",
            "\tdataAccessOptions",
            "\t\tlegacyRedirects",
            "\t\treturnErrorValuesAsNull",
            "",
        ]
        if has_inc_fact:
            model_lines.append("ref expression RangeStart")
            model_lines.append("ref expression RangeEnd")
            model_lines.append("")
        model_lines.extend(table_refs)
        model_tmdl = defn_dir / "model.tmdl"
        model_tmdl.write_text("\n".join(model_lines) + "\n", encoding="utf-8")
        written.append(model_tmdl)

        # expressions.tmdl (RangeStart / RangeEnd for Incremental Refresh)
        if has_inc_fact:
            rs = range_start or date(2000, 1, 1)
            re_d = range_end or date(max(date.today().year + 2, rs.year + 1), 1, 1)
            if re_d <= rs:
                re_d = date(rs.year + 1, rs.month, min(rs.day, 28))
            expr_tmdl = defn_dir / "expressions.tmdl"
            expr_tmdl.write_text(
                "\n".join(
                    [
                        f'expression RangeStart = #datetime({rs.year}, {rs.month}, {rs.day}, 0, 0, 0) meta [IsParameterQuery=true, Type="DateTime", IsParameterQueryRequired=true]',
                        "\tannotation PBI_ResultType = DateTime",
                        "",
                        f'expression RangeEnd = #datetime({re_d.year}, {re_d.month}, {re_d.day}, 0, 0, 0) meta [IsParameterQuery=true, Type="DateTime", IsParameterQueryRequired=true]',
                        "\tannotation PBI_ResultType = DateTime",
                        "",
                    ]
                ),
                encoding="utf-8",
            )
            written.append(expr_tmdl)

        # relationships.tmdl
        rel_tmdl = defn_dir / "relationships.tmdl"
        rel_tmdl.write_text(render_relationships_tmdl(spec.relationships), encoding="utf-8")
        written.append(rel_tmdl)

        # Dimension tables
        for d in spec.dimensions:
            t_path = Path(table_paths.get(d.name, f"analytics/{d.name}"))
            cols = table_schemas.get(d.name, [])
            content = self._render_dimension_tmdl(d, t_path, cols)
            out_f = tables_dir / f"{d.name}.tmdl"
            out_f.write_text(content, encoding="utf-8")
            written.append(out_f)

        # Fact tables
        for f in spec.facts:
            t_path = Path(table_paths.get(f.name, f"analytics/{f.name}"))
            cols = table_schemas.get(f.name, [])
            inc_col = f.incremental_refresh_date_col if enable_incremental_refresh else None
            content = self._render_fact_tmdl(
                f, t_path, cols,
                incremental_date_col=inc_col,
                rolling_years=incremental_rolling_years,
                refresh_days=incremental_refresh_days,
            )
            out_f = tables_dir / f"{f.name}.tmdl"
            out_f.write_text(content, encoding="utf-8")
            written.append(out_f)

        return written

    def _render_dimension_tmdl(
        self,
        dim: DimensionSpec,
        parquet_dir: Path,
        cols: list[tuple[str, pl.DataType]],
    ) -> str:
        lines: list[str] = []
        if dim.description:
            lines.append(f"/// {dim.description}")
        lines.append(f"table {tmdl_quote_name(dim.name)}")
        if dim.name == "DimDate":
            lines.append("\tdataCategory: Time")
        lines.append("")

        for col_name, dtype in cols:
            if col_name.startswith("_"):
                continue
            tmdl_type = _polars_to_tmdl_type(dtype)
            if dim.name == "DimDate" and col_name == "date_iso":
                tmdl_type = "dateTime"
            lines.append(f"\tcolumn {tmdl_quote_name(col_name)}")
            lines.append(f"\t\tdataType: {tmdl_type}")
            if col_name == dim.surrogate_key:
                # For DimDate (dataCategory: Time), date_iso carries the sole isKey marker.
                if dim.name != "DimDate":
                    lines.append("\t\tisKey")
                lines.append("\t\tisHidden")
            if dim.name == "DimDate" and col_name == "date_iso":
                lines.append("\t\tformatString: yyyy-mm-dd")
                lines.append("\t\tisKey")
            lines.append("\t\tsummarizeBy: none")
            lines.append(f"\t\tsourceColumn: {col_name}")
            lines.append("")

        for h_name, h_cols in dim.hierarchies.items():
            available = [c for c in h_cols if any(cn == c for cn, _ in cols)]
            if len(available) >= 2:
                lines.append(f"\thierarchy {tmdl_quote_name(h_name)}")
                for lvl in available:
                    lines.append(f"\t\tlevel {tmdl_quote_name(lvl)}")
                    lines.append(f"\t\t\tcolumn: {tmdl_quote_name(lvl)}")
                lines.append("")

        lines.append(f"\tpartition {dim.name} = m")
        lines.append("\t\tmode: import")
        lines.append("\t\tsource =")
        lines.extend(_power_query_parquet_m(parquet_dir, convert_date_iso=(dim.name == "DimDate")))
        lines.append("")
        return "\n".join(lines)

    def _render_fact_tmdl(
        self,
        fact: FactSpec,
        parquet_dir: Path,
        cols: list[tuple[str, pl.DataType]],
        *,
        incremental_date_col: str | None = None,
        rolling_years: int = 3,
        refresh_days: int = 30,
    ) -> str:
        lines: list[str] = []
        if fact.description:
            lines.append(f"/// {fact.description}")
        lines.append(f"table {tmdl_quote_name(fact.name)}")
        lines.append("")

        for m in fact.measures:
            lines.append(render_measure_tmdl(m))

        for col_name, dtype in cols:
            if col_name.startswith("_"):
                continue
            tmdl_type = _polars_to_tmdl_type(dtype)
            lines.append(f"\tcolumn {tmdl_quote_name(col_name)}")
            lines.append(f"\t\tdataType: {tmdl_type}")
            if col_name.endswith("_sk") or col_name in fact.natural_keys:
                lines.append("\t\tisHidden")
                lines.append("\t\tsummarizeBy: none")
            elif tmdl_type in ("int64", "double"):
                lines.append("\t\tsummarizeBy: sum")
            else:
                lines.append("\t\tsummarizeBy: none")
            lines.append(f"\t\tsourceColumn: {col_name}")
            lines.append("")

        if incremental_date_col:
            m_expr = _power_query_parquet_m(parquet_dir, incremental_date_col=incremental_date_col)
            lines.append("\trefreshPolicy")
            lines.append("\t\tpolicyType: basic")
            lines.append("\t\trollingWindowGranularity: year")
            lines.append(f"\t\trollingWindowPeriods: {rolling_years}")
            lines.append("\t\tincrementalGranularity: day")
            lines.append(f"\t\tincrementalPeriods: {refresh_days}")
            lines.append("\t\tincrementalPeriodsOffset: -1")
            lines.append("\t\tsourceExpression =")
            lines.extend(m_expr)
            lines.append("")
            # TOM/TMDL requires at least one partition on every table even with refreshPolicy.
            lines.append(f"\tpartition {tmdl_quote_name(fact.name)} = m")
            lines.append("\t\tmode: import")
            lines.append("\t\tsource =")
            lines.extend(m_expr)
            lines.append("")
        else:
            lines.append(f"\tpartition {tmdl_quote_name(fact.name)} = m")
            lines.append("\t\tmode: import")
            lines.append("\t\tsource =")
            lines.extend(_power_query_parquet_m(parquet_dir))
            lines.append("")

        return "\n".join(lines)
