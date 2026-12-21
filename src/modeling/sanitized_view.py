"""Strict sanitized-only data gateway that feeds the AI agent (never raw files or CDC logs)."""

from __future__ import annotations

from typing import Any

import polars as pl

from src.config.settings import TenantPaths
from src.governance import AccessContext, GovernanceService, PromptGuard
from src.metadata.metadata_registry import MetadataRegistry
from src.processing.polars_engine import PolarsEngine
from src.storage.parquet_reader import ParquetReader
from .specs import ColumnProfile, SanitizedDatasetContext, SanitizedTableProfile


class SanitizedDataService:
    """Only approved channel through which the AI modeling agent reads metadata & samples."""

    def __init__(
        self,
        *,
        tenant_id: str,
        tenant_paths: TenantPaths,
        registry: MetadataRegistry,
        governance: GovernanceService,
        max_sample_rows: int = 5,
    ) -> None:
        self.tenant_id = tenant_id
        self.paths = tenant_paths
        self.registry = registry
        self.governance = governance
        self.max_sample_rows = max_sample_rows
        self.reader = ParquetReader()

    def build_ai_context(
        self,
        table_names: list[str] | None = None,
        *,
        actor: str = "ai_modeling_agent",
    ) -> SanitizedDatasetContext:
        ai_ctx = AccessContext(
            actor=actor,
            role="AI_AGENT",
            tenant_id=self.tenant_id,
            purpose="ai_modeling",
        )
        all_tables = self.registry.list_tables()
        profiles: list[SanitizedTableProfile] = []
        blocked_total = 0

        for meta in all_tables:
            tname = meta["table_name"]
            if table_names is not None and tname not in table_names:
                continue
            if meta.get("governance_status", "APPROVED").startswith("SUSPENDED"):
                # Do not expose suspended tables until policy/schema review completes
                continue

            proc_dir = self.paths.processed_table_dir(tname)
            if not proc_dir.exists():
                continue
            df = self.reader.read_directory_polars(proc_dir)
            if df.is_empty():
                continue
            # Strip internal CDC metadata columns
            data_cols = [c for c in df.columns if not c.startswith("_cdc_") and c != "_is_deleted"]
            if "_is_deleted" in df.columns:
                df = df.filter(pl.col("_is_deleted") == False)  # noqa: E712
            df = df.select(data_cols)

            raw_sample = df.head(self.max_sample_rows).to_dicts()
            gov_res = self.governance.enforce_and_transform(
                ai_ctx,
                table_id=meta["table_id"],
                table_name=tname,
                rows=raw_sample,
                action="read_sanitized",
                primary_keys=set(meta.get("primary_keys") or []),
                sanitize_for_ai=True,
            )
            if not gov_res.allowed:
                continue
            blocked_total += gov_res.prompt_injections_blocked

            # Guard column names themselves against prompt injection
            stats = PolarsEngine.profile_dataframe(df)
            stat_by_col = {c["name"]: c for c in stats["columns"]}
            meta_cols = {c["column_name"]: c for c in self.registry.get_columns(meta["table_id"])}

            dropped = set(gov_res.dropped_columns)
            col_profiles: list[ColumnProfile] = []
            for cname in data_cols:
                if cname in dropped:
                    continue
                safe_name, flagged = PromptGuard.sanitize(cname)
                if flagged:
                    blocked_total += 1
                    continue
                mc = meta_cols.get(cname, {})
                st = stat_by_col.get(cname, {})
                col_profiles.append(
                    ColumnProfile(
                        name=safe_name,
                        dtype=st.get("dtype", mc.get("data_type", "unknown")),
                        classification=mc.get("classification", "INTERNAL"),
                        null_pct=float(st.get("null_pct", 0.0)),
                        distinct_count=int(st.get("distinct_count", 0)),
                        is_primary_key=bool(mc.get("is_primary_key", False)),
                        is_foreign_key=bool(mc.get("is_foreign_key", False)),
                        fk_target=mc.get("fk_target"),
                        numeric_min=st.get("min") if mc.get("classification") not in ("PII", "RESTRICTED", "PCI", "PHI") else None,
                        numeric_max=st.get("max") if mc.get("classification") not in ("PII", "RESTRICTED", "PCI", "PHI") else None,
                        numeric_mean=st.get("mean") if mc.get("classification") not in ("PII", "RESTRICTED", "PCI", "PHI") else None,
                    )
                )

            profiles.append(
                SanitizedTableProfile(
                    table_name=tname,
                    table_id=meta["table_id"],
                    row_count=df.height,
                    primary_keys=list(meta.get("primary_keys") or []),
                    columns=col_profiles,
                    sample_rows=gov_res.rows,
                )
            )

        return SanitizedDatasetContext(
            tenant_id=self.tenant_id,
            tables=profiles,
            prompt_injections_blocked=blocked_total,
        )
