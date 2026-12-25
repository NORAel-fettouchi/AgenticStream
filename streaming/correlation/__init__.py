"""Cross-source event correlation engine for AgenticStream.

Pure, deterministic, LLM-free correlation of USGS earthquake observations with
GDACS disaster notifications. The core logic is independent of the Flink
runtime so it can be unit tested without Docker or Kafka.
"""

from __future__ import annotations

from streaming.correlation.config import CorrelationConfig
from streaming.correlation.engine import (
    Correlator,
    correlate_pair,
)
from streaming.correlation.result import CorrelationResult

__all__ = [
    "CorrelationConfig",
    "CorrelationResult",
    "Correlator",
    "correlate_pair",
]
