"""
CSV pipeline example: read a CSV, filter rows, write output.

Creates a sample CSV, defines a pipeline in code, and runs it.

Usage:
    export MAINLAYER_API_KEY=your_api_key
    export MAINLAYER_PAYMENT_TOKEN=your_payment_token
    python examples/csv_pipeline.py
"""
import asyncio
import csv
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from pipeline import load_pipeline_from_dict
from executor import PipelineExecutor


def create_sample_csv(path: str) -> None:
    """Create a small sample sales CSV for demo purposes."""
    rows = [
        {"product": "Widget A", "revenue": "1500", "region": "US"},
        {"product": "Widget B", "revenue": "800",  "region": "EU"},
        {"product": "Widget C", "revenue": "2200", "region": "US"},
        {"product": "Widget D", "revenue": "450",  "region": "APAC"},
        {"product": "Widget E", "revenue": "3100", "region": "US"},
    ]
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["product", "revenue", "region"])
        writer.writeheader()
        writer.writerows(rows)


async def main():
    payment_token = os.environ.get("MAINLAYER_PAYMENT_TOKEN", "demo-token")

    with tempfile.TemporaryDirectory() as tmpdir:
        input_csv = os.path.join(tmpdir, "sales.csv")
        output_csv = os.path.join(tmpdir, "high_revenue.csv")

        create_sample_csv(input_csv)
        print(f"Created sample CSV: {input_csv}")

        pipeline_def = {
            "name": "csv-filter-pipeline",
            "version": "1.0",
            "description": "Filter high-revenue products from CSV",
            "cache": False,
            "resource_id": os.environ.get("MAINLAYER_RESOURCE_ID", "res_csv_demo"),
            "steps": [
                {
                    "name": "read",
                    "type": "read_csv",
                    "params": {"path": input_csv},
                },
                {
                    "name": "filter_high_revenue",
                    "type": "filter",
                    "depends_on": ["read"],
                    "params": {
                        "column": "revenue",
                        "operator": "gt",
                        "value": 1000,
                    },
                },
                {
                    "name": "write",
                    "type": "write_csv",
                    "depends_on": ["filter_high_revenue"],
                    "params": {"path": output_csv},
                },
            ],
        }

        pipeline = load_pipeline_from_dict(pipeline_def)
        executor = PipelineExecutor(cache_dir=os.path.join(tmpdir, ".cache"))

        print(f"\nRunning pipeline: {pipeline.name}")
        print(f"Steps: {[s.name for s in pipeline.steps]}")

        try:
            results = await executor.run(pipeline, payment_token)
        except Exception as e:
            print(f"\nError: {e}")
            print("Ensure MAINLAYER_API_KEY and MAINLAYER_PAYMENT_TOKEN are set.")
            return

        print("\n--- Results ---")
        for step_name, result in results.items():
            if isinstance(result, dict) and "data" not in result:
                print(f"  {step_name}: {result}")
            elif isinstance(result, dict):
                print(f"  {step_name}: {result.get('rows', 0)} rows")

        if os.path.exists(output_csv):
            print(f"\nOutput CSV written to: {output_csv}")
            with open(output_csv) as f:
                print(f.read())


if __name__ == "__main__":
    asyncio.run(main())
