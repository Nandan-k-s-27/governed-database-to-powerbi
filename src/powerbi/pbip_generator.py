"""PBIP + PBIR report generator producing Desktop-compatible Power BI projects.

Does NOT manipulate undocumented binary .pbix internals. Generates documented
.pbip, definition.pbir, TMDL semantic model, PBIR report pages, and a desktop
guide for opening & saving as .pbix (plus incremental refresh licensing notes).
"""

from __future__ import annotations

from datetime import date, timedelta
import json
import uuid
from pathlib import Path
from typing import Any

import polars as pl
from pydantic import BaseModel, Field

from src.config.control_plane import ControlPlaneDB, utc_now_iso
from src.config.settings import TenantPaths
from src.modeling.specs import FactSpec, StarSchemaSpec
from src.modeling.surrogate_keys import UNKNOWN_SK, date_to_surrogate_key
from src.storage.parquet_reader import ParquetReader
from src.warehouse.snapshot_publisher import WarehouseSnapshotPublisher
from .report_validator import PBIPValidationReport, ReportValidator
from .tmdl_generator import TMDLGenerator


class PBIPBuildResult(BaseModel):
    model_id: str
    project_name: str
    pbip_path: str
    output_dir: str
    warehouse_version: int
    model_version: int
    pages_generated: list[str] = Field(default_factory=list)
    files_written: int = 0
    validation: PBIPValidationReport


def _pbir_column_ref(table: str, col: str) -> dict[str, Any]:
    return {
        "Column": {
            "Expression": {"SourceRef": {"Entity": table}},
            "Property": col,
        }
    }


def _pbir_measure_ref(table: str, measure: str) -> dict[str, Any]:
    return {
        "Measure": {
            "Expression": {"SourceRef": {"Entity": table}},
            "Property": measure,
        }
    }


def _visual_card(visual_id: str, x: int, y: int, w: int, h: int, table: str, measure_name: str) -> dict[str, Any]:
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/1.3.0/schema.json",
        "name": visual_id,
        "position": {"x": x, "y": y, "z": 0, "width": w, "height": h, "tabOrder": 0},
        "visual": {
            "visualType": "card",
            "query": {
                "queryState": {
                    "Values": {
                        "projections": [
                            {
                                "field": _pbir_measure_ref(table, measure_name),
                                "queryRef": f"{table}.{measure_name}",
                                "active": True,
                            }
                        ]
                    }
                }
            },
        },
    }


def _visual_chart(
    visual_id: str,
    visual_type: str,
    x: int,
    y: int,
    w: int,
    h: int,
    cat_table: str,
    cat_col: str,
    val_table: str,
    measure_name: str,
) -> dict[str, Any]:
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/1.3.0/schema.json",
        "name": visual_id,
        "position": {"x": x, "y": y, "z": 0, "width": w, "height": h, "tabOrder": 0},
        "visual": {
            "visualType": visual_type,
            "query": {
                "queryState": {
                    "Category": {
                        "projections": [
                            {
                                "field": _pbir_column_ref(cat_table, cat_col),
                                "queryRef": f"{cat_table}.{cat_col}",
                                "active": True,
                            }
                        ]
                    },
                    "Y": {
                        "projections": [
                            {
                                "field": _pbir_measure_ref(val_table, measure_name),
                                "queryRef": f"{val_table}.{measure_name}",
                                "active": True,
                            }
                        ]
                    },
                }
            },
        },
    }


def _visual_slicer(visual_id: str, x: int, y: int, w: int, h: int, table: str, col: str) -> dict[str, Any]:
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/1.3.0/schema.json",
        "name": visual_id,
        "position": {"x": x, "y": y, "z": 0, "width": w, "height": h, "tabOrder": 0},
        "visual": {
            "visualType": "slicer",
            "query": {
                "queryState": {
                    "Values": {
                        "projections": [
                            {
                                "field": _pbir_column_ref(table, col),
                                "queryRef": f"{table}.{col}",
                                "active": True,
                            }
                        ]
                    }
                }
            },
        },
    }


_WINDOWS_RESERVED_NAMES = {
    "CON", "PRN", "AUX", "NUL",
    "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
    "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
}


class PBIPGenerator:
    """Generates a complete, validated .pbip folder (SemanticModel TMDL + Report PBIR)."""

    def __init__(
        self,
        tenant_paths: TenantPaths,
        control_plane: ControlPlaneDB,
    ) -> None:
        self.paths = tenant_paths
        self.cp = control_plane
        self.publisher = WarehouseSnapshotPublisher(tenant_paths, control_plane)
        self.tmdl = TMDLGenerator()
        self.validator = ReportValidator()
        self.reader = ParquetReader()

    def generate(
        self,
        spec: StarSchemaSpec,
        project_name: str = "BusinessIntelligence",
        *,
        enable_incremental_refresh: bool = True,
    ) -> PBIPBuildResult:
        snap = self.publisher.current_pointer()
        if snap is None:
            raise RuntimeError("No published warehouse snapshot found. Run warehouse transformation first.")

        safe_project = "".join(c for c in project_name if c.isalnum() or c in ("_", "-", " ")).strip(" .") or "BIModel"
        if safe_project.upper() in _WINDOWS_RESERVED_NAMES:
            safe_project = f"{safe_project}_BI"
        out_dir = self.paths.powerbi / safe_project
        sem_dir = out_dir / f"{safe_project}.SemanticModel"
        rep_dir = out_dir / f"{safe_project}.Report"
        out_dir.mkdir(parents=True, exist_ok=True)
        sem_dir.mkdir(parents=True, exist_ok=True)
        rep_dir.mkdir(parents=True, exist_ok=True)

        # Read actual published Parquet schemas and derive RangeStart/RangeEnd bounds (no guesses)
        table_schemas: dict[str, list[tuple[str, pl.DataType]]] = {}
        fact_dates: list[date] = []
        inc_cols_by_fact = {
            f.name: f.incremental_refresh_date_col
            for f in spec.facts
            if enable_incremental_refresh and f.incremental_refresh_date_col
        }
        for t_name, t_dir in snap.tables.items():
            df = self.reader.read_directory_polars(Path(t_dir))
            table_schemas[t_name] = list(df.schema.items())
            d_col = inc_cols_by_fact.get(t_name)
            if d_col and d_col in df.columns and not df.is_empty():
                for raw_d in df[d_col].drop_nulls().to_list():
                    sk = date_to_surrogate_key(raw_d)
                    if sk != UNKNOWN_SK:
                        fact_dates.append(date(sk // 10000, (sk // 100) % 100, sk % 100))

        if fact_dates:
            min_d = min(fact_dates)
            max_d = max(fact_dates)
            range_start: date | None = min_d
            range_end: date | None = max_d + timedelta(days=1)
            rolling_years = max(3, (max(date.today().year, max_d.year) - min_d.year) + 1)
        else:
            range_start = None
            range_end = None
            rolling_years = 3

        written: list[Path] = []

        # 1. Root .pbip file
        pbip_path = out_dir / f"{safe_project}.pbip"
        pbip_doc = {
            "version": "1.0",
            "artifacts": [{"report": {"path": f"{safe_project}.Report"}}],
            "settings": {"enableAutoRecovery": True},
        }
        pbip_path.write_text(json.dumps(pbip_doc, indent=2), encoding="utf-8")
        written.append(pbip_path)

        # 2. SemanticModel (TMDL) pointing at stable analytics/<table>/current/ dirs
        stable_paths = self.publisher.ensure_current_dirs()
        tmdl_files = self.tmdl.generate(
            spec,
            semantic_model_dir=sem_dir,
            table_paths=stable_paths,
            table_schemas=table_schemas,
            enable_incremental_refresh=enable_incremental_refresh,
            incremental_rolling_years=rolling_years,
            range_start=range_start,
            range_end=range_end,
        )
        written.extend(tmdl_files)

        # 3. Report (PBIR)
        rep_files, pages_generated = self._generate_pbir_report(
            spec, rep_dir, f"{safe_project}.SemanticModel", table_schemas
        )
        written.extend(rep_files)

        # 4. Desktop & Licensing Guide (honest PBIX workflow + incremental refresh caveats)
        guide_path = out_dir / "POWERBI_DESKTOP_GUIDE.md"
        guide_path.write_text(
            self._render_desktop_guide(safe_project, spec, enable_incremental_refresh),
            encoding="utf-8",
        )
        written.append(guide_path)

        # 5. Deterministic Validation
        validation = self.validator.validate_project(
            pbip_path,
            expect_incremental_refresh=enable_incremental_refresh and any(
                f.incremental_refresh_date_col for f in spec.facts
            ),
        )

        model_id = f"pbi_{uuid.uuid4().hex[:12]}"
        with self.cp.transaction() as conn:
            conn.execute(
                """
                INSERT INTO powerbi_models (
                    model_id, tenant_id, project_name, model_version,
                    warehouse_version, output_path, status, validation_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    model_id,
                    self.paths.tenant_id,
                    safe_project,
                    spec.model_version,
                    snap.version,
                    str(pbip_path),
                    "VALIDATED" if validation.valid else "INVALID",
                    validation.model_dump_json(),
                    utc_now_iso(),
                ),
            )

        return PBIPBuildResult(
            model_id=model_id,
            project_name=safe_project,
            pbip_path=str(pbip_path),
            output_dir=str(out_dir),
            warehouse_version=snap.version,
            model_version=spec.model_version,
            pages_generated=pages_generated,
            files_written=len(written),
            validation=validation,
        )

    def _generate_pbir_report(
        self,
        spec: StarSchemaSpec,
        rep_dir: Path,
        sem_model_rel_name: str,
        table_schemas: dict[str, list[tuple[str, pl.DataType]]],
    ) -> tuple[list[Path], list[str]]:
        written: list[Path] = []
        defn_dir = rep_dir / "definition"
        pages_dir = defn_dir / "pages"
        pages_dir.mkdir(parents=True, exist_ok=True)

        pbir = rep_dir / "definition.pbir"
        pbir.write_text(
            json.dumps(
                {
                    "version": "4.0",
                    "datasetReference": {"byPath": {"path": f"../{sem_model_rel_name}"}},
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        written.append(pbir)

        version_json = defn_dir / "version.json"
        version_json.write_text(
            json.dumps(
                {
                    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
                    "version": "2.0.0",
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        written.append(version_json)

        report_json = defn_dir / "report.json"
        report_json.write_text(
            json.dumps(
                {
                    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/1.2.0/schema.json",
                    "themeCollection": {},
                    "settings": {"hideVisualContainerHeader": False},
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        written.append(report_json)

        page_ids: list[str] = []
        page_names: list[str] = []

        primary_fact: FactSpec = spec.facts[0]
        # Page 1: Executive Overview (tailored to discovered domain & measures!)
        exec_id, exec_files = self._build_overview_page(pages_dir, spec, primary_fact, table_schemas)
        page_ids.append(exec_id)
        page_names.append("Executive Overview")
        written.extend(exec_files)

        # Page 2+: One domain detail page per business dimension (up to 3)
        for dim in spec.dimensions[:3]:
            if dim.name == "DimDate":
                continue
            d_id, d_files = self._build_dimension_page(pages_dir, primary_fact, dim.name, table_schemas)
            if d_id:
                page_ids.append(d_id)
                page_names.append(f"{dim.name.removeprefix('Dim')} Breakdown")
                written.extend(d_files)

        pages_meta = pages_dir / "pages.json"
        pages_meta.write_text(
            json.dumps(
                {
                    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json",
                    "pageOrder": page_ids,
                    "activePageName": page_ids[0],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        written.append(pages_meta)
        return written, page_names

    def _build_overview_page(
        self,
        pages_dir: Path,
        spec: StarSchemaSpec,
        fact: FactSpec,
        table_schemas: dict[str, list[tuple[str, pl.DataType]]],
    ) -> tuple[str, list[Path]]:
        page_id = "page_overview"
        p_dir = pages_dir / page_id
        v_dir = p_dir / "visuals"
        v_dir.mkdir(parents=True, exist_ok=True)
        written: list[Path] = []

        page_json = p_dir / "page.json"
        page_json.write_text(
            json.dumps(
                {
                    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/1.3.0/schema.json",
                    "name": page_id,
                    "displayName": "Executive Overview",
                    "displayOption": "FitToPage",
                    "height": 720,
                    "width": 1280,
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        written.append(page_json)

        # KPI Cards row (top)
        for idx, m in enumerate(fact.measures[:4]):
            vid = f"kpi_{idx}"
            vd = v_dir / vid
            vd.mkdir(parents=True, exist_ok=True)
            vf = vd / "visual.json"
            vf.write_text(
                json.dumps(_visual_card(vid, 20 + idx * 310, 20, 290, 120, fact.name, m.name), indent=2),
                encoding="utf-8",
            )
            written.append(vf)

        # Time trend line chart if DimDate exists
        primary_measure = fact.measures[1].name if len(fact.measures) > 1 else fact.measures[0].name
        if "DimDate" in table_schemas:
            vd = v_dir / "trend_time"
            vd.mkdir(parents=True, exist_ok=True)
            vf = vd / "visual.json"
            vf.write_text(
                json.dumps(
                    _visual_chart(
                        "trend_time", "lineChart", 20, 170, 760, 320,
                        "DimDate", "year_month", fact.name, primary_measure,
                    ),
                    indent=2,
                ),
                encoding="utf-8",
            )
            written.append(vf)

            sd = v_dir / "slicer_year"
            sd.mkdir(parents=True, exist_ok=True)
            sf = sd / "visual.json"
            sf.write_text(
                json.dumps(_visual_slicer("slicer_year", 810, 170, 440, 100, "DimDate", "year"), indent=2),
                encoding="utf-8",
            )
            written.append(sf)

        # Breakdown bar chart against first business dimension
        biz_dim = next((d for d in spec.dimensions if d.name != "DimDate"), None)
        if biz_dim and biz_dim.name in table_schemas:
            dim_cols = [c for c, _ in table_schemas[biz_dim.name] if not c.startswith("_") and c != biz_dim.surrogate_key]
            cat_col = next((c for c in dim_cols if any(k in c.lower() for k in ("category", "city", "region", "segment", "name"))), dim_cols[0] if dim_cols else biz_dim.surrogate_key)
            vd = v_dir / "breakdown_dim"
            vd.mkdir(parents=True, exist_ok=True)
            vf = vd / "visual.json"
            vf.write_text(
                json.dumps(
                    _visual_chart(
                        "breakdown_dim", "clusteredBarChart", 810, 290, 440, 390,
                        biz_dim.name, cat_col, fact.name, primary_measure,
                    ),
                    indent=2,
                ),
                encoding="utf-8",
            )
            written.append(vf)

        return page_id, written

    def _build_dimension_page(
        self,
        pages_dir: Path,
        fact: FactSpec,
        dim_name: str,
        table_schemas: dict[str, list[tuple[str, pl.DataType]]],
    ) -> tuple[str | None, list[Path]]:
        if dim_name not in table_schemas:
            return None, []
        cols = [c for c, _ in table_schemas[dim_name] if not c.startswith("_") and not c.endswith("_sk")]
        if not cols:
            return None, []
        page_id = f"page_{dim_name.lower()}"
        p_dir = pages_dir / page_id
        v_dir = p_dir / "visuals"
        v_dir.mkdir(parents=True, exist_ok=True)
        written: list[Path] = []

        label = dim_name.removeprefix("Dim")
        pj = p_dir / "page.json"
        pj.write_text(
            json.dumps(
                {
                    "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/1.3.0/schema.json",
                    "name": page_id,
                    "displayName": f"{label} Analysis",
                    "displayOption": "FitToPage",
                    "height": 720,
                    "width": 1280,
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        written.append(pj)

        primary_measure = fact.measures[1].name if len(fact.measures) > 1 else fact.measures[0].name
        for idx, col in enumerate(cols[:2]):
            vid = f"{dim_name.lower()}_chart_{idx}"
            vd = v_dir / vid
            vd.mkdir(parents=True, exist_ok=True)
            vf = vd / "visual.json"
            vf.write_text(
                json.dumps(
                    _visual_chart(
                        vid, "clusteredColumnChart", 20 + idx * 630, 60, 600, 560,
                        dim_name, col, fact.name, primary_measure,
                    ),
                    indent=2,
                ),
                encoding="utf-8",
            )
            written.append(vf)
        return page_id, written

    @staticmethod
    def _render_desktop_guide(
        project_name: str,
        spec: StarSchemaSpec,
        enable_incremental_refresh: bool,
    ) -> str:
        inc_note = (
            """
## Incremental Refresh Configuration & Licensing Limitations

- `RangeStart` and `RangeEnd` Power Query parameters and `refreshPolicy` annotations are generated on fact tables with date columns.
- **Important**: Scheduled Incremental Refresh requires **Power BI Pro, Premium Per User (PPU), Power BI Premium, or Microsoft Fabric** capacity after publishing to the Power BI Service. It does **not** run automatically in Power BI Desktop alone.
- The local Parquet analytical warehouse update process remains completely independent of Power BI refresh.
"""
            if enable_incremental_refresh
            else ""
        )
        return f"""# Opening `{project_name}.pbip` in Power BI Desktop

This project was generated using Microsoft's documented **PBIP + TMDL + PBIR** format.
It does **not** tamper with undocumented binary `.pbix` internals.

## Steps to Open & Export `.pbix`

1. Install **Power BI Desktop** (latest release with PBIP / TMDL preview enabled if prompted: *File → Options → Preview features → Power BI Project (.pbip) save option* and *Store semantic model using TMDL format*).
2. Open `{project_name}.pbip`.
3. Click **Refresh** to load the local governed ZSTD Parquet tables from `analytics/`.
4. Verify Model View relationships (single-direction many-to-one star schema) and Report pages.
5. Choose **File → Save As → Power BI file (.pbix)** to produce the final `.pbix` delivery artifact.

## Model Summary

- **Business domain**: `{spec.business_domain}`
- **Model version**: `v{spec.model_version}`
- **Dimensions**: {", ".join(d.name for d in spec.dimensions)}
- **Facts**: {", ".join(f.name for f in spec.facts)}
- **Recommended KPIs**: {", ".join(spec.recommended_kpis)}
{inc_note}"""
