"""
Pipeline definition and loader for the Data Pipeline Agent.
Pipelines are defined in YAML and describe a series of steps to execute.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import yaml

logger = logging.getLogger(__name__)


@dataclass
class StepConfig:
    name: str
    type: str                          # e.g. "read_csv", "filter", "transform", "write_csv"
    params: dict[str, Any] = field(default_factory=dict)
    depends_on: list[str] = field(default_factory=list)


@dataclass
class PipelineConfig:
    name: str
    version: str
    description: str
    steps: list[StepConfig]
    cache: bool = True
    resource_id: Optional[str] = None  # Mainlayer resource ID for billing


def load_pipeline(path: str | Path) -> PipelineConfig:
    """
    Load a pipeline definition from a YAML file.

    Example YAML:
        name: my-pipeline
        version: "1.0"
        description: "ETL for sales data"
        cache: true
        resource_id: "res_abc123"
        steps:
          - name: read
            type: read_csv
            params:
              path: data/input.csv
          - name: filter
            type: filter
            depends_on: [read]
            params:
              column: revenue
              operator: gt
              value: 1000
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Pipeline file not found: {path}")

    raw = yaml.safe_load(path.read_text())
    _validate_pipeline_schema(raw)

    steps = [
        StepConfig(
            name=s["name"],
            type=s["type"],
            params=s.get("params", {}),
            depends_on=s.get("depends_on", []),
        )
        for s in raw.get("steps", [])
    ]

    return PipelineConfig(
        name=raw["name"],
        version=str(raw.get("version", "1.0")),
        description=raw.get("description", ""),
        steps=steps,
        cache=raw.get("cache", True),
        resource_id=raw.get("resource_id"),
    )


def load_pipeline_from_dict(data: dict) -> PipelineConfig:
    """Load a PipelineConfig from a plain dict (for testing)."""
    _validate_pipeline_schema(data)
    steps = [
        StepConfig(
            name=s["name"],
            type=s["type"],
            params=s.get("params", {}),
            depends_on=s.get("depends_on", []),
        )
        for s in data.get("steps", [])
    ]
    return PipelineConfig(
        name=data["name"],
        version=str(data.get("version", "1.0")),
        description=data.get("description", ""),
        steps=steps,
        cache=data.get("cache", True),
        resource_id=data.get("resource_id"),
    )


def _validate_pipeline_schema(raw: dict) -> None:
    """Raise ValueError if the pipeline definition is missing required fields."""
    if "name" not in raw:
        raise ValueError("Pipeline must have a 'name' field")
    if "steps" not in raw or not isinstance(raw["steps"], list):
        raise ValueError("Pipeline must have a 'steps' list")
    for i, step in enumerate(raw["steps"]):
        if "name" not in step:
            raise ValueError(f"Step {i} is missing a 'name' field")
        if "type" not in step:
            raise ValueError(f"Step '{step.get('name', i)}' is missing a 'type' field")
