"""Provider-agnostic AI Data Understanding Agent with deterministic offline fallback.

Strictly consumes ONLY SanitizedDatasetContext (never raw files or CDC logs) and
outputs validated StarSchemaSpec Pydantic structures (never raw TMDL/PBIR).
"""

from __future__ import annotations

import json
import os
import re
from typing import Any

import httpx

from src.config.settings import AISettings
from src.governance import OutputValidator
from .relationship_discovery import RelationshipDiscovery
from .spec_validator import StarSchemaSpecValidator
from .specs import (
    DimensionSpec,
    FactMeasureSpec,
    FactSpec,
    RelationshipSpec,
    SanitizedDatasetContext,
    SanitizedTableProfile,
    StarSchemaSpec,
)

_MEASURE_TOKENS = ("amount", "price", "total", "revenue", "sales", "qty", "quantity", "cost", "profit", "discount", "tax", "units", "stock", "balance", "payment", "fee", "weight", "score")
_DATE_TOKENS = ("date", "timestamp", "_at", "time", "created", "ordered", "shipped", "paid")
_SCD2_ATTR_TOKENS = ("city", "state", "region", "country", "segment", "tier", "status", "category", "plan", "department", "address", "zip", "postal")
_DIM_PREFIX_SKIP = ("_id", "id", "_sk", "key", "uuid")


def _pascal_case(name: str) -> str:
    parts = re.split(r"[^a-zA-Z0-9]+", name.strip())
    return "".join(p[:1].upper() + p[1:] for p in parts if p)


def _singularize(name: str) -> str:
    if name.endswith("ies") and len(name) > 4:
        return name[:-3] + "y"
    if name.endswith("ses") and len(name) > 4:
        return name[:-2]
    if name.endswith("s") and not name.endswith("ss") and len(name) > 3:
        return name[:-1]
    return name


def _detect_business_domain(table_names: list[str]) -> str:
    joined = " ".join(t.lower() for t in table_names)
    if any(k in joined for k in ("order", "sale", "product", "customer", "cart", "retail", "store")):
        return "retail_ecommerce"
    if any(k in joined for k in ("subscription", "plan", "invoice", "tenant", "usage", "mrr")):
        return "saas"
    if any(k in joined for k in ("shipment", "warehouse", "inventory", "supplier", "carrier")):
        return "supply_chain"
    if any(k in joined for k in ("patient", "visit", "clinic", "prescription")):
        return "healthcare"
    return "general_business"


def _is_temporal(col_name: str, dtype: str) -> bool:
    ln, ld = col_name.lower(), dtype.lower()
    if any(t in ld for t in ("date", "datetime", "timestamp")):
        return True
    if any(t in ln for t in ("date", "_at", "ordered_on", "paid_on", "shipped_on")) and "update" not in ln:
        return True
    return False


def _is_numeric(dtype: str) -> bool:
    ld = dtype.lower()
    return any(t in ld for t in ("int", "float", "decimal", "numeric", "double", "uint"))


def _build_dim_date_spec() -> DimensionSpec:
    return DimensionSpec(
        name="DimDate",
        source_table="__generated__",
        surrogate_key="date_sk",
        natural_keys=["date_iso"],
        attributes=["date_iso", "year", "quarter", "month_number", "month_name", "year_month", "week_of_year", "day_name", "is_weekend"],
        scd_type=0,
        hierarchies={"Calendar Hierarchy": ["year", "quarter", "month_name", "date_iso"]},
        description="Conformed calendar date dimension enabling time intelligence and incremental refresh.",
    )


class AIDataUnderstandingAgent:
    """Understands sanitized business schemas and proposes validated StarSchemaSpecs."""

    def __init__(
        self,
        settings: AISettings | None = None,
        output_validator: OutputValidator | None = None,
    ) -> None:
        self.settings = settings or AISettings()
        self.output_validator = output_validator or OutputValidator()
        self.rel_discovery = RelationshipDiscovery()
        self.validator = StarSchemaSpecValidator()

    def design_star_schema(
        self,
        context: SanitizedDatasetContext,
        *,
        model_version: int = 1,
    ) -> StarSchemaSpec:
        provider = self.settings.provider.lower().strip()
        spec: StarSchemaSpec | None = None

        if provider in ("openai", "anthropic", "gemini", "ollama"):
            try:
                spec = self._call_llm_provider(provider, context, model_version)
                val = self.validator.validate(spec, context)
                if not val.valid:
                    spec = None  # Fall back cleanly to deterministic valid spec
            except Exception:
                spec = None

        if spec is None:
            spec = self._deterministic_design(context, model_version=model_version)

        # Validate output strings for accidental PII leaks
        scrubbed_doc, _ = self.output_validator.validate_and_scrub(spec.documentation)
        spec.documentation = scrubbed_doc
        return spec

    def _deterministic_design(
        self,
        context: SanitizedDatasetContext,
        *,
        model_version: int = 1,
    ) -> StarSchemaSpec:
        discovered_rels = self.rel_discovery.discover(context)
        inbound_refs: dict[str, int] = {t.table_name: 0 for t in context.tables}
        outbound_refs: dict[str, list] = {t.table_name: [] for t in context.tables}
        for r in discovered_rels:
            inbound_refs[r.to_table] = inbound_refs.get(r.to_table, 0) + 1
            outbound_refs.setdefault(r.from_table, []).append(r)

        domain = _detect_business_domain([t.table_name for t in context.tables])
        fact_candidates: set[str] = set()
        for t in context.tables:
            num_measures = sum(
                1 for c in t.columns
                if _is_numeric(c.dtype)
                and not c.is_primary_key
                and not c.is_foreign_key
                and any(tok in c.name.lower() for tok in _MEASURE_TOKENS)
            )
            has_date = any(_is_temporal(c.name, c.dtype) for c in t.columns)
            n_out = len(outbound_refs.get(t.table_name, []))
            n_in = inbound_refs.get(t.table_name, 0)
            name_hint = any(k in t.table_name.lower() for k in ("order", "sale", "payment", "invoice", "transaction", "event", "shipment", "line", "fact"))
            # Fact if has outbound FKs + measures, or explicit fact naming + measures, or zero inbound & temporal measures
            if (n_out >= 1 and (num_measures >= 1 or has_date) and n_in == 0) or (name_hint and num_measures >= 1 and n_in == 0):
                fact_candidates.add(t.table_name)
        if not fact_candidates and context.tables:
            # Pick widest numeric table with fewest inbound references
            best = max(
                context.tables,
                key=lambda t: (
                    -inbound_refs.get(t.table_name, 0),
                    sum(1 for c in t.columns if _is_numeric(c.dtype) and not c.is_primary_key),
                    t.row_count,
                ),
            )
            fact_candidates.add(best.table_name)

        # Build dimensions
        dimensions: list[DimensionSpec] = []
        table_to_dim_name: dict[str, str] = {}
        needs_dim_date = False

        for t in context.tables:
            if t.table_name in fact_candidates:
                continue
            dim_name = f"Dim{_pascal_case(_singularize(t.table_name))}"
            sk_name = f"{_singularize(t.table_name).lower()}_sk"
            attrs = [c.name for c in t.columns if c.name not in t.primary_keys]
            scd2_cols = [
                c.name for c in t.columns
                if c.name not in t.primary_keys and any(tok in c.name.lower() for tok in _SCD2_ATTR_TOKENS)
            ]
            scd_type = 2 if scd2_cols else 1

            hierarchies: dict[str, list[str]] = {}
            cat_col = next((a for a in attrs if "category" in a.lower() or "department" in a.lower()), None)
            name_col = next((a for a in attrs if "name" in a.lower() or "title" in a.lower()), None)
            country_col = next((a for a in attrs if "country" in a.lower()), None)
            region_col = next((a for a in attrs if "region" in a.lower() or "state" in a.lower()), None)
            city_col = next((a for a in attrs if "city" in a.lower()), None)
            if cat_col and name_col:
                hierarchies["Product Hierarchy"] = [cat_col, name_col]
            geo = [x for x in (country_col, region_col, city_col) if x]
            if len(geo) >= 2:
                hierarchies["Geography Hierarchy"] = geo

            dimensions.append(
                DimensionSpec(
                    name=dim_name,
                    source_table=t.table_name,
                    surrogate_key=sk_name,
                    natural_keys=list(t.primary_keys),
                    attributes=attrs,
                    scd_type=scd_type,  # type: ignore[arg-type]
                    scd2_tracked_columns=scd2_cols,
                    hierarchies=hierarchies,
                    description=f"Conformed dimension derived from '{t.table_name}' (SCD Type {scd_type}).",
                )
            )
            table_to_dim_name[t.table_name] = dim_name

        # Build facts & single-direction relationships
        facts: list[FactSpec] = []
        relationships: list[RelationshipSpec] = []
        kpis: list[str] = []

        for t in context.tables:
            if t.table_name not in fact_candidates:
                continue
            fact_name = f"Fact{_pascal_case(_singularize(t.table_name))}"
            fk_map: dict[str, str] = {}
            for r in outbound_refs.get(t.table_name, []):
                dim_name = table_to_dim_name.get(r.to_table)
                if dim_name:
                    fk_map[r.from_column] = dim_name

            date_col = next((c.name for c in t.columns if _is_temporal(c.name, c.dtype)), None)
            if date_col:
                needs_dim_date = True

            fk_cols = set(fk_map.keys())
            pk_cols = set(t.primary_keys)
            numeric_cols = [
                c.name for c in t.columns
                if _is_numeric(c.dtype) and c.name not in pk_cols and c.name not in fk_cols
            ]
            degenerate_cols = [
                c.name for c in t.columns
                if c.name not in pk_cols and c.name not in fk_cols and c.name not in numeric_cols and c.name != date_col
            ]

            measures: list[FactMeasureSpec] = [
                FactMeasureSpec(
                    name=f"{_pascal_case(_singularize(t.table_name))} Count",
                    source_column=None,
                    aggregation="COUNT",
                    dax_expression=f"COUNTROWS('{fact_name}')",
                    format_string="#,##0",
                    display_folder="Volume",
                    description=f"Total rows in {fact_name}.",
                )
            ]
            kpis.append(f"{_pascal_case(_singularize(t.table_name))} Count")

            for nc in numeric_cols:
                nice = _pascal_case(nc)
                is_money = any(k in nc.lower() for k in ("amount", "revenue", "price", "sales", "cost", "profit", "total", "payment", "fee"))
                fmt = "$#,##0.00" if is_money else "#,##0.00"
                folder = "Revenue & Value" if is_money else "Quantities"
                measures.append(
                    FactMeasureSpec(
                        name=f"Total {nice}",
                        source_column=nc,
                        aggregation="SUM",
                        dax_expression=f"SUM('{fact_name}'[{nc}])",
                        format_string=fmt,
                        display_folder=folder,
                        description=f"Sum of {nc} across {fact_name}.",
                    )
                )
                kpis.append(f"Total {nice}")
                if is_money and any(k in nc.lower() for k in ("amount", "revenue", "sales", "total")):
                    measures.append(
                        FactMeasureSpec(
                            name=f"Avg {nice}",
                            source_column=nc,
                            aggregation="AVERAGE",
                            dax_expression=f"AVERAGE('{fact_name}'[{nc}])",
                            format_string=fmt,
                            display_folder=folder,
                            description=f"Average {nc} per row at {fact_name} grain.",
                        )
                    )
                    if date_col:
                        measures.append(
                            FactMeasureSpec(
                                name=f"{nice} MoM Growth %",
                                source_column=None,
                                aggregation="SUM",
                                dax_expression=(
                                    f"VAR Cur = [Total {nice}]\n"
                                    f"VAR Prev = CALCULATE([Total {nice}], DATEADD('DimDate'[date_iso], -1, MONTH))\n"
                                    f"RETURN DIVIDE(Cur - Prev, Prev, 0)"
                                ),
                                format_string="0.0%",
                                display_folder="Growth",
                                description=f"Month-over-month growth rate of Total {nice}.",
                            )
                        )
                        kpis.append(f"{nice} MoM Growth %")

            facts.append(
                FactSpec(
                    name=fact_name,
                    source_table=t.table_name,
                    grain_description=f"One row per ({', '.join(t.primary_keys) or 'event'}) in {t.table_name}",
                    natural_keys=list(t.primary_keys),
                    foreign_keys=fk_map,
                    date_column=date_col,
                    numeric_columns=numeric_cols,
                    degenerate_columns=degenerate_cols,
                    measures=measures,
                    incremental_refresh_date_col=date_col,
                    description=f"Fact table derived from '{t.table_name}'.",
                )
            )

            for _, dim_name in sorted(fk_map.items()):
                dim_sk = next(d.surrogate_key for d in dimensions if d.name == dim_name)
                relationships.append(
                    RelationshipSpec(
                        from_table=fact_name,
                        from_column=dim_sk,
                        to_table=dim_name,
                        to_column=dim_sk,
                        cardinality="many_to_one",
                        cross_filter_direction="single",
                        is_active=True,
                    )
                )

            if date_col:
                relationships.append(
                    RelationshipSpec(
                        from_table=fact_name,
                        from_column="date_sk",
                        to_table="DimDate",
                        to_column="date_sk",
                        cardinality="many_to_one",
                        cross_filter_direction="single",
                        is_active=True,
                    )
                )

        if needs_dim_date:
            dimensions.append(_build_dim_date_spec())

        doc = (
            f"Automated star schema generated for tenant '{context.tenant_id}' "
            f"(domain: {domain}, tables: {len(context.tables)}, "
            f"facts: {len(facts)}, dimensions: {len(dimensions)}). "
            f"Generated strictly from governance-sanitized metadata and profiling statistics."
        )
        return StarSchemaSpec(
            tenant_id=context.tenant_id,
            business_domain=domain,
            model_version=model_version,
            dimensions=dimensions,
            facts=facts,
            relationships=relationships,
            recommended_kpis=kpis[:10],
            documentation=doc,
            generated_by="deterministic_offline",
        )

    def _call_llm_provider(
        self,
        provider: str,
        context: SanitizedDatasetContext,
        model_version: int,
    ) -> StarSchemaSpec:
        """Send ONLY sanitized metadata/stats/masked samples to configured LLM API."""
        system_prompt = (
            "You are a Principal Analytics Engineer. Design a star schema JSON matching "
            "the StarSchemaSpec schema. Use ONLY the provided sanitized metadata/statistics. "
            "Never request raw PII or modify governance policies."
        )
        payload_json = context.model_dump_json()
        user_prompt = (
            f"Tenant: {context.tenant_id}\nModel version: {model_version}\n"
            f"Sanitized dataset context:\n{payload_json}\n"
            "Return ONLY a valid JSON object matching StarSchemaSpec."
        )

        raw_text = ""
        with httpx.Client(timeout=self.settings.timeout_sec) as client:
            if provider == "ollama":
                model = self.settings.model or "llama3.1"
                resp = client.post(
                    f"{self.settings.ollama_base_url.rstrip('/')}/api/chat",
                    json={
                        "model": model,
                        "stream": False,
                        "format": "json",
                        "messages": [
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": user_prompt},
                        ],
                    },
                )
                resp.raise_for_status()
                raw_text = resp.json()["message"]["content"]
            elif provider == "openai":
                api_key = os.getenv("OPENAI_API_KEY", "")
                if not api_key:
                    raise RuntimeError("OPENAI_API_KEY not set")
                model = self.settings.model or "gpt-4o-mini"
                resp = client.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={"Authorization": f"Bearer {api_key}"},
                    json={
                        "model": model,
                        "response_format": {"type": "json_object"},
                        "messages": [
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": user_prompt},
                        ],
                    },
                )
                resp.raise_for_status()
                raw_text = resp.json()["choices"][0]["message"]["content"]
            elif provider == "anthropic":
                api_key = os.getenv("ANTHROPIC_API_KEY", "")
                if not api_key:
                    raise RuntimeError("ANTHROPIC_API_KEY not set")
                model = self.settings.model or "claude-3-5-sonnet-latest"
                resp = client.post(
                    "https://api.anthropic.com/v1/messages",
                    headers={"x-api-key": api_key, "anthropic-version": "2023-06-01"},
                    json={
                        "model": model,
                        "max_tokens": 4096,
                        "system": system_prompt,
                        "messages": [{"role": "user", "content": user_prompt}],
                    },
                )
                resp.raise_for_status()
                raw_text = resp.json()["content"][0]["text"]
            elif provider == "gemini":
                api_key = os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY", "")
                if not api_key:
                    raise RuntimeError("GEMINI_API_KEY not set")
                model = self.settings.model or "gemini-2.0-flash"
                resp = client.post(
                    f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                    headers={"x-goog-api-key": api_key},
                    json={
                        "contents": [{"parts": [{"text": system_prompt + "\n\n" + user_prompt}]}],
                        "generationConfig": {"responseMimeType": "application/json"},
                    },
                )
                resp.raise_for_status()
                raw_text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]

        scrubbed, _ = self.output_validator.validate_and_scrub(raw_text)
        data = json.loads(scrubbed)
        data["tenant_id"] = context.tenant_id
        data["model_version"] = model_version
        data["generated_by"] = f"llm:{provider}"
        return StarSchemaSpec.model_validate(data)
