"""Durable log rotation reference implementation and validator."""

from .model import Limits, ValidationGate, ValidationReport
from .pipeline import LogCollector, LogWriter, PipelineResult
from .acceptance import run_validation

__all__ = [
    "Limits",
    "ValidationGate",
    "ValidationReport",
    "LogCollector",
    "LogWriter",
    "PipelineResult",
    "run_validation",
]

__version__ = "1.0.0"
