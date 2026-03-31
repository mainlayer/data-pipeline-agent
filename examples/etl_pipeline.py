"""
ETL pipeline example: extract → transform → load with custom step handlers.

Demonstrates:
  - Registering custom step types on PipelineExecutor
  - Multi-step dependency chains
  - Mainlayer per-run payment

Usage:
    export MAINLAYER_API_KEY=your_api_key
    export MAINLAYER_PAYMENT_TOKEN=your_payment_token
    python examples/etl_pipeline.py
"""
import asyncio
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from pipeline import load_pipeline_from_dict, StepConfig
from executor import PipelineExecutor


# --- Register custom ETL step types ---

@PipelineExecutor.register_handler("extract_api")
async def extract_api(step: StepConfig, deps: dict, ctx: dict) -> dict:
    """Simulate extracting records from an external API."""
    endpoint = step.params.get("endpoint", "https://api.example.com/data")
    limit = step.params.get("limit", 10)
    # In production: use httpx to call the real endpoint
    records = [
        {"id": i, "name": f"Record {i}", "value": i * 100}
        for i in range(1, limit + 1)
    ]
    print(f"  [extract_api] Fetched {len(records)} records from {endpoint}")
    return {"records": records, "count": len(records)}


@PipelineExecutor.register_handler("transform_normalize")
async def transform_normalize(step: StepConfig, deps: dict, ctx: dict) -> dict:
    """Normalize a numeric field to 0-1 range."""
    source = deps.get(step.depends_on[0], {}) if step.depends_on else {}
    records = source.get("records", [])
    field = step.params.get("field", "value")

    values = [r[field] for r in records if field in r]
    max_val = max(values) if values else 1
    min_val = min(values) if values else 0
    spread = (max_val - min_val) or 1

    normalized = [
        {**r, f"{field}_norm": round((r[field] - min_val) / spread, 4)}
        for r in records
    ]
    print(f"  [transform_normalize] Normalized '{field}' for {len(normalized)} records")
    return {"records": normalized, "count": len(normalized)}


@PipelineExecutor.register_handler("load_db")
async def load_db(step: StepConfig, deps: dict, ctx: dict) -> dict:
    """Simulate loading records into a database."""
    source = deps.get(step.depends_on[0], {}) if step.depends_on else {}
    records = source.get("records", [])
    table = step.params.get("table", "output_table")
    # In production: insert into Postgres/Supabase/etc.
    print(f"  [load_db] Loaded {len(records)} records into table '{table}'")
    return {"loaded": len(records), "table": table}


async def main():
    payment_token = os.environ.get("MAINLAYER_PAYMENT_TOKEN", "demo-token")

    pipeline_def = {
        "name": "etl-normalize-pipeline",
        "version": "1.0",
        "description": "Extract from API, normalize values, load to DB",
        "cache": False,
        "resource_id": os.environ.get("MAINLAYER_RESOURCE_ID", "res_etl_demo"),
        "steps": [
            {
                "name": "extract",
                "type": "extract_api",
                "params": {
                    "endpoint": "https://api.example.com/records",
                    "limit": 5,
                },
            },
            {
                "name": "transform",
                "type": "transform_normalize",
                "depends_on": ["extract"],
                "params": {"field": "value"},
            },
            {
                "name": "load",
                "type": "load_db",
                "depends_on": ["transform"],
                "params": {"table": "normalized_records"},
            },
        ],
    }

    pipeline = load_pipeline_from_dict(pipeline_def)
    executor = PipelineExecutor()

    print(f"Running ETL pipeline: {pipeline.name}")
    print(f"Steps: {[s.name for s in pipeline.steps]}\n")

    try:
        results = await executor.run(pipeline, payment_token)
    except Exception as e:
        print(f"\nError: {e}")
        print("Ensure MAINLAYER_API_KEY and MAINLAYER_PAYMENT_TOKEN are set.")
        return

    print("\n--- Pipeline Results ---")
    for step_name, result in results.items():
        if isinstance(result, dict):
            display = {k: v for k, v in result.items() if k != "records"}
            print(f"  {step_name}: {display}")

    load_result = results.get("load", {})
    print(f"\nDone. Loaded {load_result.get('loaded', 0)} records into '{load_result.get('table')}'.")


if __name__ == "__main__":
    asyncio.run(main())
