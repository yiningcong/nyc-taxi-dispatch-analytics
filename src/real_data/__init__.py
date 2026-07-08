"""Real external data adapters for dispatch analytics."""

from src.real_data.tlc_data_adapter import (  # noqa: F401
    EventBundle,
    build_workflow1_events_from_tlc,
    load_tlc_month,
    load_tlc_sample,
)
