"""Deterministic validator for generated PBIP, TMDL semantic model, and PBIR JSON files."""

from __future__ import annotations

import json
import re
from pathlib import Path

from pydantic import BaseModel, Field


class PBIPValidationReport(BaseModel):
    valid: bool
    errors: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    tables_found: list[str] = Field(default_factory=list)
    relationships_count: int = 0
    measures_count: int = 0
    pages_count: int = 0
    incremental_refresh_configured: bool = False


class ReportValidator:
    """Validates PBIP structure, TMDL table/relationship/measure syntax, and PBIR JSON."""

    def validate_project(
        self,
        pbip_path: Path,
        *,
        expect_incremental_refresh: bool = False,
    ) -> PBIPValidationReport:
        errors: list[str] = []
        warnings: list[str] = []
        tables_found: list[str] = []
        rel_count = 0
        measure_count = 0
        pages_count = 0
        inc_configured = False

        pbip_path = Path(pbip_path)
        if not pbip_path.exists():
            return PBIPValidationReport(valid=False, errors=[f"Missing PBIP file: {pbip_path}"])

        try:
            pbip_doc = json.loads(pbip_path.read_text(encoding="utf-8"))
        except Exception as exc:
            return PBIPValidationReport(valid=False, errors=[f"Invalid PBIP JSON: {exc}"])

        if not pbip_doc.get("artifacts"):
            errors.append("PBIP file missing 'artifacts' array.")

        proj_root = pbip_path.parent
        rep_rel = pbip_doc.get("artifacts", [{}])[0].get("report", {}).get("path", "")
        rep_dir = proj_root / rep_rel
        pbir_path = rep_dir / "definition.pbir"
        if not pbir_path.exists():
            errors.append(f"Missing definition.pbir at {pbir_path}")
            return PBIPValidationReport(valid=False, errors=errors)

        pbir_doc = json.loads(pbir_path.read_text(encoding="utf-8"))
        sem_rel = pbir_doc.get("datasetReference", {}).get("byPath", {}).get("path", "")
        sem_dir = (rep_dir / sem_rel).resolve()
        defn_dir = sem_dir / "definition"
        if not (sem_dir / "definition.pbism").exists():
            errors.append(f"Missing definition.pbism at {sem_dir}")
        if not (defn_dir / "model.tmdl").exists():
            errors.append(f"Missing model.tmdl at {defn_dir}")

        # Validate TMDL tables
        tables_dir = defn_dir / "tables"
        table_cols: dict[str, set[str]] = {}
        table_measures: dict[str, set[str]] = {}
        if not tables_dir.exists():
            errors.append("Missing definition/tables directory.")
        else:
            for tf in sorted(tables_dir.glob("*.tmdl")):
                txt = tf.read_text(encoding="utf-8")
                t_name = tf.stem
                tables_found.append(t_name)
                cols = set(re.findall(r"^\tcolumn\s+'?([^'\r\n]+)'?\s*$", txt, flags=re.M))
                table_cols[t_name] = cols
                measures = re.findall(r"^\tmeasure\s+'?([^'=\r\n]+)'?\s*=", txt, flags=re.M)
                table_measures[t_name] = {m.strip() for m in measures}
                measure_count += len(measures)
                if "refreshPolicy" in txt:
                    inc_configured = True
                    if "sourceExpression" not in txt:
                        errors.append(f"Table '{t_name}' defines refreshPolicy without sourceExpression.")
                if "partition " not in txt:
                    errors.append(f"Table '{t_name}' is missing a partition definition.")
                key_count = len(re.findall(r"^\t\tisKey\s*$", txt, flags=re.M))
                if key_count > 1:
                    errors.append(f"Table '{t_name}' marks {key_count} columns with isKey (at most 1 allowed).")

        # Validate RangeStart/RangeEnd expressions if incremental refresh expected
        expr_path = defn_dir / "expressions.tmdl"
        if expect_incremental_refresh:
            if not expr_path.exists():
                errors.append("Incremental refresh expected, but expressions.tmdl is missing.")
            else:
                e_txt = expr_path.read_text(encoding="utf-8")
                if "RangeStart" not in e_txt or "RangeEnd" not in e_txt:
                    errors.append("expressions.tmdl missing RangeStart/RangeEnd parameters.")
            if not inc_configured:
                errors.append("Incremental refresh expected, but no table contains refreshPolicy.")

        # Validate relationships.tmdl (endpoints, duplicates, cycles)
        rel_path = defn_dir / "relationships.tmdl"
        if rel_path.exists():
            import networkx as nx
            r_txt = rel_path.read_text(encoding="utf-8")
            blocks = [b.strip() for b in r_txt.split("relationship ") if b.strip()]
            rel_count = len(blocks)
            active_pairs: set[tuple[str, str]] = set()
            rel_graph = nx.DiGraph()
            for b in blocks:
                fm = re.search(r"fromColumn:\s*'?([^'.]+)'?\.'?([^'\r\n]+)'?", b)
                tm = re.search(r"toColumn:\s*'?([^'.]+)'?\.'?([^'\r\n]+)'?", b)
                if not fm or not tm:
                    errors.append(f"Malformed relationship block: {b[:80]}")
                    continue
                ft, fc = fm.group(1), fm.group(2)
                tt, tc = tm.group(1), tm.group(2)
                if ft not in table_cols or fc not in table_cols[ft]:
                    errors.append(f"Relationship references missing column {ft}.{fc}")
                if tt not in table_cols or tc not in table_cols[tt]:
                    errors.append(f"Relationship references missing column {tt}.{tc}")
                if "isActive: false" not in b:
                    if (ft, tt) in active_pairs:
                        errors.append(f"Duplicate active relationship between {ft} and {tt}.")
                    active_pairs.add((ft, tt))
                    rel_graph.add_edge(ft, tt)
                if "bothDirections" in b:
                    warnings.append(f"Bi-directional filter detected on {ft}->{tt}.")
            if not nx.is_directed_acyclic_graph(rel_graph):
                errors.append("Circular active relationship detected in relationships.tmdl.")

        # Validate PBIR pages, visual JSON, and cross-check visual Entity/Property refs against TMDL
        pages_meta = rep_dir / "definition" / "pages" / "pages.json"
        if not pages_meta.exists():
            errors.append("Missing PBIR pages/pages.json.")
        else:
            pm = json.loads(pages_meta.read_text(encoding="utf-8"))
            order = pm.get("pageOrder", [])
            pages_count = len(order)
            for pid in order:
                p_file = rep_dir / "definition" / "pages" / pid / "page.json"
                if not p_file.exists():
                    errors.append(f"Missing page.json for page '{pid}'")
                else:
                    json.loads(p_file.read_text(encoding="utf-8"))
                for vf in (rep_dir / "definition" / "pages" / pid / "visuals").rglob("visual.json"):
                    v_doc = json.loads(vf.read_text(encoding="utf-8"))
                    q_state = v_doc.get("visual", {}).get("query", {}).get("queryState", {})
                    for bucket in q_state.values():
                        for proj in bucket.get("projections", []):
                            fld = proj.get("field", {})
                            if "Column" in fld:
                                ent = fld["Column"]["Expression"]["SourceRef"]["Entity"]
                                prop = fld["Column"]["Property"]
                                if ent not in table_cols or prop not in table_cols[ent]:
                                    errors.append(f"Visual '{vf.parent.name}' references missing column {ent}.{prop}")
                            elif "Measure" in fld:
                                ent = fld["Measure"]["Expression"]["SourceRef"]["Entity"]
                                prop = fld["Measure"]["Property"]
                                if ent not in table_measures or prop not in table_measures[ent]:
                                    errors.append(f"Visual '{vf.parent.name}' references missing measure {ent}.[{prop}]")

        return PBIPValidationReport(
            valid=(len(errors) == 0),
            errors=errors,
            warnings=warnings,
            tables_found=sorted(tables_found),
            relationships_count=rel_count,
            measures_count=measure_count,
            pages_count=pages_count,
            incremental_refresh_configured=inc_configured,
        )
