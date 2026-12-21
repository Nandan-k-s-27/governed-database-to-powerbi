"""FastAPI monitoring & BI platform API backed strictly by real tenant state."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse

from src.config import PlatformSettings, validate_tenant_id
from src.pipeline import TenantPipeline

_STATIC_DIR = Path(__file__).parent / "static"


def create_app(settings: PlatformSettings | None = None) -> FastAPI:
    cfg = settings or PlatformSettings()
    app = FastAPI(
        title="AI-Powered Automated BI Platform",
        version="0.1.0",
        description="Real-time backend monitoring, governance, lineage, warehouse, and forecast API.",
    )

    def _pipe(tenant_id: str) -> TenantPipeline:
        try:
            tid = validate_tenant_id(tenant_id)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        db_file = cfg.storage_root / tid / "metadata" / "control_plane.db"
        if not db_file.exists():
            # Never auto-create empty tenant folders on read-only probes/typos
            raise HTTPException(status_code=404, detail=f"Tenant '{tid}' not found.")
        return TenantPipeline(tid, settings=cfg)

    @app.get("/", response_class=HTMLResponse)
    def dashboard() -> FileResponse:
        return FileResponse(_STATIC_DIR / "dashboard.html")

    @app.get("/api/tenants")
    def list_tenants() -> dict[str, Any]:
        root = cfg.storage_root
        if not root.exists():
            return {"tenants": []}
        tenants = sorted(
            p.name for p in root.iterdir()
            if p.is_dir() and not p.name.startswith("_") and (p / "metadata" / "control_plane.db").exists()
        )
        return {"tenants": tenants}

    @app.get("/api/{tenant_id}/metrics")
    def get_metrics(tenant_id: str) -> dict[str, Any]:
        return _pipe(tenant_id).monitor.metrics.collect_all()

    @app.get("/api/{tenant_id}/health")
    def get_health(tenant_id: str) -> dict[str, Any]:
        return _pipe(tenant_id).monitor.health_summary()

    @app.get("/api/{tenant_id}/audit")
    def get_audit(tenant_id: str, limit: int = Query(default=50, ge=1, le=500)) -> dict[str, Any]:
        pipe = _pipe(tenant_id)
        ok, count = pipe.audit.verify_integrity()
        return {"integrity_valid": ok, "verified_count": count, "entries": pipe.audit.recent(limit=limit)}

    @app.get("/api/{tenant_id}/lineage")
    def get_lineage(tenant_id: str, limit: int = Query(default=100, ge=1, le=500)) -> dict[str, Any]:
        return {"edges": _pipe(tenant_id).lineage.list_edges(limit=limit)}

    @app.get("/api/{tenant_id}/batches")
    def get_batches(tenant_id: str, limit: int = Query(default=50, ge=1, le=200)) -> dict[str, Any]:
        return {"batches": _pipe(tenant_id).batches.list_batches(limit=limit)}

    @app.get("/api/{tenant_id}/checkpoints")
    def get_checkpoints(tenant_id: str) -> dict[str, Any]:
        return {"checkpoints": [c.model_dump() for c in _pipe(tenant_id).checkpoints.list_all()]}

    @app.get("/api/{tenant_id}/dlq")
    def get_dlq(tenant_id: str) -> dict[str, Any]:
        return {"open_events": _pipe(tenant_id).dlq.list_open()}

    @app.get("/api/{tenant_id}/forecast")
    def get_forecast(
        tenant_id: str,
        horizon: int = Query(default=6, ge=1, le=24),
        fact_table: str | None = None,
    ) -> dict[str, Any]:
        pipe = _pipe(tenant_id)
        try:
            return pipe.forecast_demand(fact_table=fact_table, horizon=horizon).model_dump()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/{tenant_id}/recover")
    def recover(tenant_id: str) -> dict[str, Any]:
        count = _pipe(tenant_id).recovery.recover_interrupted_batches()
        return {"recovered_batches": count}

    return app


app = create_app()
