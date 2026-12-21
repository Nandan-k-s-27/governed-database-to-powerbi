"""Microsoft Presidio-powered PII detection & anonymization (with offline-safe registry)."""

from __future__ import annotations

import logging
import re
from typing import Any

from presidio_analyzer import AnalyzerEngine, Pattern, PatternRecognizer, RecognizerRegistry
from presidio_analyzer.nlp_engine import NlpArtifacts
from presidio_anonymizer import AnonymizerEngine
from presidio_anonymizer.entities import OperatorConfig

logger = logging.getLogger(__name__)


class _MinimalOfflineNlpEngine:
    """Offline Presidio NLP engine wrapper avoiding runtime model downloads when spaCy models are absent.

    Allows Presidio's full AnalyzerEngine + PatternRecognizer scoring, context boosting,
    and overlap resolution to run deterministically on any laptop without internet access.
    """

    engine_name = "offline_blank"

    def __init__(self) -> None:
        self._loaded = True

    def load(self) -> None:
        self._loaded = True

    def is_loaded(self) -> bool:
        return self._loaded

    def is_stopword(self, word: str, language: str = "en") -> bool:
        return word.lower() in {"the", "a", "an", "and", "or", "is", "of", "to", "in", "for"}

    def is_punct(self, word: str, language: str = "en") -> bool:
        return bool(word) and all(not c.isalnum() for c in word)

    def get_supported_entities(self) -> list[str]:
        return []

    def get_supported_languages(self) -> list[str]:
        return ["en"]

    def process_text(self, text: str, language: str = "en") -> NlpArtifacts:
        tokens = list(re.finditer(r"\S+", text))
        return NlpArtifacts(
            entities=[],
            tokens=None,
            tokens_indices=[m.start() for m in tokens],
            lemmas=[m.group(0).lower() for m in tokens],
            nlp_engine=self,
            language=language,
            scores=[],
        )

    def process_batch(self, texts: list[str], language: str = "en", batch_size: int = 1, n_process: int = 1):
        for t in texts:
            yield t, self.process_text(t, language)


def _build_custom_recognizers() -> list[PatternRecognizer]:
    return [
        PatternRecognizer(
            supported_entity="EMAIL_ADDRESS",
            patterns=[Pattern("email_pat", r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b", 0.9)],
            context=["email", "mail", "contact"],
        ),
        PatternRecognizer(
            supported_entity="PHONE_NUMBER",
            patterns=[
                Pattern("intl_phone", r"(?<!\d)(?:\+?\d{1,3}[\s.-]?)?(?:\(\d{2,4}\)[\s.-]?)?\d{3,5}[\s.-]?\d{3,5}(?!\d)", 0.55),
                Pattern("in_phone", r"(?<!\d)(?:\+91[\s-]?)?[6-9]\d{9}(?!\d)", 0.8),
            ],
            context=["phone", "mobile", "tel", "contact", "cell"],
        ),
        PatternRecognizer(
            supported_entity="US_SSN",
            patterns=[Pattern("ssn_pat", r"\b(?!000|666|9\d\d)\d{3}-(?!00)\d{2}-(?!0000)\d{4}\b", 0.9)],
            context=["ssn", "social security", "tax"],
        ),
        PatternRecognizer(
            supported_entity="IN_PAN",
            patterns=[Pattern("in_pan_pat", r"\b[A-Z]{5}\d{4}[A-Z]\b", 0.85)],
            context=["pan", "tax", "income"],
        ),
        PatternRecognizer(
            supported_entity="IN_AADHAAR",
            patterns=[Pattern("in_aadhaar_pat", r"\b[2-9]\d{3}\s\d{4}\s\d{4}\b", 0.85)],
            context=["aadhaar", "aadhar", "uid"],
        ),
        PatternRecognizer(
            supported_entity="CREDIT_CARD",
            patterns=[Pattern("cc_pat", r"\b(?:\d[ -]*?){13,16}\b", 0.6)],
            context=["card", "credit", "debit", "visa", "mastercard", "pan"],
        ),
        PatternRecognizer(
            supported_entity="API_SECRET",
            patterns=[
                Pattern("sk_key", r"\b(?:sk|pk|ghp|AKIA)[A-Za-z0-9_-]{16,}\b", 0.95),
            ],
            context=["key", "token", "secret", "password"],
        ),
    ]


class PresidioPIIDetector:
    """Wraps Microsoft Presidio AnalyzerEngine + AnonymizerEngine cleanly."""

    def __init__(self, score_threshold: float = 0.6) -> None:
        self.score_threshold = score_threshold
        self.anonymizer = AnonymizerEngine()
        self.nlp_backend = "presidio_pattern_recognizers"
        self.analyzer = self._init_analyzer()

    def _init_analyzer(self) -> AnalyzerEngine:
        # Try full spaCy-backed Presidio only if an English model is already locally installed
        try:
            import spacy

            for model_name in ("en_core_web_sm", "en_core_web_md", "en_core_web_lg"):
                if spacy.util.is_package(model_name):
                    from presidio_analyzer.nlp_engine import NlpEngineProvider

                    provider = NlpEngineProvider(
                        nlp_configuration={
                            "nlp_engine_name": "spacy",
                            "models": [{"lang_code": "en", "model_name": model_name}],
                        }
                    )
                    engine = AnalyzerEngine(nlp_engine=provider.create_engine())
                    for rec in _build_custom_recognizers():
                        engine.registry.add_recognizer(rec)
                    self.nlp_backend = f"spacy:{model_name}"
                    return engine
        except Exception as exc:
            logger.debug("Using offline Presidio pattern registry (%s)", exc)

        # Offline-safe Presidio registry using built-in + custom pattern recognizers
        registry = RecognizerRegistry()
        for rec in _build_custom_recognizers():
            registry.add_recognizer(rec)
        # Also include Presidio's offline-safe built-in recognizers (skip EmailRecognizer which invokes tldextract HTTP fetch)
        try:
            from presidio_analyzer.predefined_recognizers import (
                CreditCardRecognizer,
                IbanRecognizer,
                IpRecognizer,
            )
            for cls in (CreditCardRecognizer, IbanRecognizer, IpRecognizer):
                registry.add_recognizer(cls())
        except Exception:
            pass
        return AnalyzerEngine(
            registry=registry,
            nlp_engine=_MinimalOfflineNlpEngine(),  # type: ignore[arg-type]
            supported_languages=["en"],
        )

    def detect_text(self, text: str, *, context_hint: str | None = None) -> list[dict[str, Any]]:
        if not text or not isinstance(text, str):
            return []
        # Prepend contextual hint only internally if safe? No, keep spans clean: pass context words
        kwargs: dict[str, Any] = {
            "text": text,
            "language": "en",
            "score_threshold": self.score_threshold,
        }
        if context_hint:
            kwargs["context"] = [context_hint]
        results = self.analyzer.analyze(**kwargs)
        # Guard against short numeric IDs triggering phone false positives
        filtered: list[dict[str, Any]] = []
        for r in results:
            snippet = text[r.start : r.end]
            digits = sum(c.isdigit() for c in snippet)
            if r.entity_type == "PHONE_NUMBER" and digits < 7:
                continue
            if r.entity_type == "CREDIT_CARD" and not self._passes_luhn(snippet):
                continue
            filtered.append(
                {
                    "entity_type": r.entity_type,
                    "start": r.start,
                    "end": r.end,
                    "score": round(float(r.score), 3),
                }
            )
        return filtered

    def anonymize_text(self, text: str) -> str:
        if not text or not isinstance(text, str):
            return text
        found = self.detect_text(text)
        if not found:
            return text
        from presidio_analyzer import RecognizerResult

        rec_results = [
            RecognizerResult(
                entity_type=f["entity_type"],
                start=f["start"],
                end=f["end"],
                score=f["score"],
            )
            for f in found
        ]
        operators = {
            f["entity_type"]: OperatorConfig("replace", {"new_value": f"<{f['entity_type']}>"})
            for f in found
        }
        return self.anonymizer.anonymize(
            text=text, analyzer_results=rec_results, operators=operators
        ).text

    @staticmethod
    def _passes_luhn(raw: str) -> bool:
        digits = [int(c) for c in raw if c.isdigit()]
        if not (13 <= len(digits) <= 19):
            return False
        total = 0
        for i, d in enumerate(reversed(digits)):
            if i % 2 == 1:
                d *= 2
                if d > 9:
                    d -= 9
            total += d
        return total % 10 == 0
