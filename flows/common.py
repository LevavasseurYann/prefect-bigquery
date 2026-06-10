"""Shared utilities for all flows: state hooks, tags, owner."""
from __future__ import annotations

import logging
from typing import Any

FLOW_OWNER = "data-platform"
DEFAULT_TAGS = ["hr"]

_alert_log = logging.getLogger("hr_pipeline.alerts")


def on_flow_failure(flow: Any, flow_run: Any, state: Any) -> None:
    """Log a structured alert on flow failure.

    Single integration point for alerting — wire Slack/PagerDuty here.
    Equivalent of Airflow's on_failure_callback in dags/common.py.
    """
    _alert_log.error(
        "FLOW FAILURE | flow=%s | run=%s | state=%s",
        getattr(flow, "name", "unknown"),
        getattr(flow_run, "name", "unknown"),
        getattr(state, "name", "unknown"),
    )
