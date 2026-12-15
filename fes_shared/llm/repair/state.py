"""Values exchanged by the caller-driven repair engine."""
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RepairRequest:
    attempt: int
    mode: str
    draft: dict | None
    feedback: Any
    allowed_paths: list[str]
    allowed_remove_paths: list[str]
    previous_error: str | None
    original_result: Any
    previous_result: Any
    previous_error_kind: str | None = None

    def metadata(self):
        return {
            'attempt': self.attempt, 'mode': self.mode,
            'fields': list(self.allowed_paths),
            'allowed_remove_paths': list(self.allowed_remove_paths),
            'validation_feedback': self.feedback,
            'previous_error': self.previous_error,
            'previous_error_kind': self.previous_error_kind,
        }


@dataclass(frozen=True)
class RepairStep:
    status: str
    draft: dict | None
    request: RepairRequest | None = None
    error: str | None = None
    failure_kind: str | None = None
    previous_error: str | None = None
    previous_error_kind: str | None = None
