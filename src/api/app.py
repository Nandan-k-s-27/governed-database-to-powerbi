"""FastAPI monitoring & BI platform API backed strictly by real tenant state."""

from __future__ import annotations

import hmac
import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse

from src.config import FileLockBusyError, PlatformSettings, file_lock, validate_tenant_id
from src.pipeline import TenantPipeline

_STATIC_DIR = Path(__file__).parent / "static"


def _extract_api_token(request: Request) -> str | None:
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        tok = auth[7:].strip()
        if tok:
            return tok
    api_key = request.headers.get("x-api-key", "").strip()
    return api_key or None


def create_app(
    settings: PlatformSettings | None = None,
    *,
    api_token: str | None = None,
    require_auth: bool = False,
) -> FastAPI:
    cfg = settings or PlatformSettings()
    configured_token = (
        api_token.strip() if api_token is not None else os.getenv("DB2PBIP_API_TOKEN", "").strip()
    ) or None
    app = FastAPI(
        title="AI-Powered Automated BI Platform",
        version="0.1.0",
        description="Real-time backend monitoring, governance, lineage, warehouse, and forecast API.",
    )

    @app.middleware("http")
    async def auth_middleware(request: Request, call_next):
        is_mutating = request.method not in {"GET", "HEAD", "OPTIONS"}
        is_api = request.url.path.startswith("/api/")
        must_auth = is_mutating or (is_api and (require_auth or configured_token is not None))
        if must_auth:
            if configured_token is None:
                return JSONResponse(
                    status_code=503,
                    content={"detail": "API authentication token (DB2PBIP_API_TOKEN) is not configured."},
                )
            provided = _extract_api_token(request)
            if provided is None or not hmac.compare_digest(provided, configured_token):
                return JSONResponse(
                    status_code=401,
                    content={"detail": "Invalid or missing API token."},
                )
        return await call_next(request)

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
    def recover(
        tenant_id: str,
        stale_after_seconds: float = Query(default=900.0, gt=0),
    ) -> dict[str, Any]:
        pipe = _pipe(tenant_id)
        try:
            with file_lock(pipe.paths.lock_file, blocking=False):
                count = pipe.recovery.recover_interrupted_batches(
                    stale_after_seconds=stale_after_seconds
                )
        except FileLockBusyError as exc:
            raise HTTPException(
                status_code=409,
                detail=f"Tenant '{pipe.tenant_id}' pipeline is currently active; refusing recovery.",
            ) from exc
        return {"recovered_batches": count}

    return app


app = create_app()
