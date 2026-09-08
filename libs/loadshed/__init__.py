"""Ingestion backpressure / load-shedding library (Phases 6+8, stdlib only)."""

from .priorities import (
    P0,
    P1,
    P2,
    P3,
    P4,
    PRIORITIES,
    LoadShedder,
    classify,
    hot_partition_report,
    route,
)

__all__ = [
    "P0",
    "P1",
    "P2",
    "P3",
    "P4",
    "PRIORITIES",
    "LoadShedder",
    "classify",
    "hot_partition_report",
    "route",
]
