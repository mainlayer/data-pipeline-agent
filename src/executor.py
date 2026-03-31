"""
Pipeline execution engine for the Data Pipeline Agent.
Resolves step dependencies, executes steps in order, and caches results.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from pathlib import Path
from typing import Any, Optional

from pipeline import PipelineConfig, StepConfig
from payment import verify_payment, PaymentError

logger = logging.getLogger(__name__)


class ResultCache:
    """Simple file-based result cache keyed by pipeline name + step name."""

    def __init__(self, cache_dir: str = ".pipeline_cache"):
        self._dir = Path(cache_dir)
        self._dir.mkdir(parents=True, exist_ok=True)

    def _key(self, pipeline_name: str, step_name: str, params: dict) -> str:
        raw = json.dumps({"pipeline": pipeline_name, "step": step_name, "params": params},
                         sort_keys=True)
        return hashlib.sha256(raw.encode()).hexdigest()[:16]

    def get(self, pipeline_name: str, step_name: str, params: dict) -> Optional[Any]:
        key = self._key(pipeline_name, step_name, params)
        cache_file = self._dir / f"{key}.json"
        if cache_file.exists():
            logger.info(f"Cache HIT for step '{step_name}' (key={key})")
            return json.loads(cache_file.read_text())
        return None

    def set(self, pipeline_name: str, step_name: str, params: dict, value: Any) -> None:
        key = self._key(pipeline_name, step_name, params)
        cache_file = self._dir / f"{key}.json"
        cache_file.write_text(json.dumps(value))
        logger.info(f"Cache SET for step '{step_name}' (key={key})")


class PipelineExecutor:
    """
    Executes a PipelineConfig step by step, verifying payment first.
    """

    STEP_HANDLERS: dict[str, Any] = {}

    def __init__(self, cache_dir: str = ".pipeline_cache"):
        self._cache = ResultCache(cache_dir)

    async def run(
        self,
        pipeline: PipelineConfig,
        payment_token: str,
        context: Optional[dict] = None,
    ) -> dict[str, Any]:
        """
        Run all steps in a pipeline after verifying payment.

        Args:
            pipeline:      Loaded PipelineConfig.
            payment_token: Mainlayer payment token for this run.
            context:       Optional initial context dict passed to steps.

        Returns:
            Dict of step_name -> step_result for all executed steps.

        Raises:
            PaymentError: If payment verification fails.
        """
        resource_id = pipeline.resource_id or ""
        authorized = await verify_payment(resource_id, payment_token)
        if not authorized:
            raise PaymentError(resource_id)

        results: dict[str, Any] = dict(context or {})
        start_time = time.monotonic()

        logger.info(f"Starting pipeline '{pipeline.name}' v{pipeline.version}")

        for step in pipeline.steps:
            step_result = await self._execute_step(pipeline, step, results)
            results[step.name] = step_result

        elapsed = time.monotonic() - start_time
        logger.info(
            f"Pipeline '{pipeline.name}' completed in {elapsed:.2f}s "
            f"({len(pipeline.steps)} steps)"
        )

        return results

    async def _execute_step(
        self,
        pipeline: PipelineConfig,
        step: StepConfig,
        context: dict[str, Any],
    ) -> Any:
        """Execute a single step, using cache if enabled."""
        # Check cache
        if pipeline.cache:
            cached = self._cache.get(pipeline.name, step.name, step.params)
            if cached is not None:
                return cached

        logger.info(f"Executing step '{step.name}' (type={step.type})")

        # Resolve handler
        handler = self.STEP_HANDLERS.get(step.type)
        if handler is None:
            handler = _default_step_handler

        # Gather dependency outputs
        deps = {dep: context.get(dep) for dep in step.depends_on}

        result = await handler(step, deps, context)

        # Store in cache
        if pipeline.cache:
            self._cache.set(pipeline.name, step.name, step.params, result)

        return result

    @classmethod
    def register_handler(cls, step_type: str):
        """Decorator to register a custom step handler."""
        def decorator(fn):
            cls.STEP_HANDLERS[step_type] = fn
            return fn
        return decorator


async def _default_step_handler(
    step: StepConfig,
    deps: dict[str, Any],
    context: dict[str, Any],
) -> dict:
    """
    Default stub handler — replace with real logic or register custom handlers.
    Returns a summary of what would have been done.
    """
    await asyncio.sleep(0)  # yield to event loop
    return {
        "step": step.name,
        "type": step.type,
        "params": step.params,
        "dependencies_resolved": list(deps.keys()),
        "status": "ok",
    }


# --- Built-in step handlers ---

@PipelineExecutor.register_handler("read_csv")
async def handle_read_csv(step: StepConfig, deps: dict, ctx: dict) -> dict:
    """Read a CSV file and return row count + column names."""
    import csv
    path = step.params.get("path", "")
    try:
        with open(path, newline="") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
        return {"rows": len(rows), "columns": reader.fieldnames or [], "data": rows}
    except FileNotFoundError:
        return {"rows": 0, "columns": [], "data": [], "error": f"File not found: {path}"}


@PipelineExecutor.register_handler("filter")
async def handle_filter(step: StepConfig, deps: dict, ctx: dict) -> dict:
    """Filter rows from a dependency's dataset."""
    source_name = step.depends_on[0] if step.depends_on else None
    source = deps.get(source_name, {}) if source_name else {}
    data = source.get("data", [])

    col = step.params.get("column", "")
    op = step.params.get("operator", "eq")
    val = step.params.get("value")

    def matches(row: dict) -> bool:
        row_val = row.get(col)
        try:
            row_val = float(row_val)
            val_f = float(val)
            return {"gt": row_val > val_f, "lt": row_val < val_f,
                    "eq": row_val == val_f, "gte": row_val >= val_f,
                    "lte": row_val <= val_f}.get(op, False)
        except (TypeError, ValueError):
            return str(row_val) == str(val)

    filtered = [r for r in data if matches(r)]
    return {"rows": len(filtered), "data": filtered}


@PipelineExecutor.register_handler("write_csv")
async def handle_write_csv(step: StepConfig, deps: dict, ctx: dict) -> dict:
    """Write data to a CSV file."""
    import csv
    source_name = step.depends_on[0] if step.depends_on else None
    source = deps.get(source_name, {}) if source_name else {}
    data = source.get("data", [])
    path = step.params.get("path", "output.csv")

    if data:
        with open(path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)

    return {"written": len(data), "path": path}
