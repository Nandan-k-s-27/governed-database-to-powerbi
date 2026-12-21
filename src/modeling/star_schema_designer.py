"""Orchestrator combining SanitizedDataService -> AI Agent -> Deterministic Validator."""

from __future__ import annotations

from .ai_schema_analyzer import AIDataUnderstandingAgent
from .sanitized_view import SanitizedDataService
from .spec_validator import SpecValidationResult, StarSchemaSpecValidator
from .specs import StarSchemaSpec


class StarSchemaDesigner:
    """Produces a validated StarSchemaSpec exclusively from sanitized inputs."""

    def __init__(
        self,
        sanitized_service: SanitizedDataService,
        ai_agent: AIDataUnderstandingAgent | None = None,
        validator: StarSchemaSpecValidator | None = None,
    ) -> None:
        self.sanitized_service = sanitized_service
        self.ai_agent = ai_agent or AIDataUnderstandingAgent()
        self.validator = validator or StarSchemaSpecValidator()

    def design_and_validate(
        self,
        table_names: list[str] | None = None,
        *,
        model_version: int = 1,
    ) -> tuple[StarSchemaSpec, SpecValidationResult]:
        ctx = self.sanitized_service.build_ai_context(table_names=table_names)
        spec = self.ai_agent.design_star_schema(ctx, model_version=model_version)
        val = self.validator.validate(spec, ctx)
        if not val.valid:
            raise ValueError(f"Star schema validation failed: {val.errors}")
        return spec, val
