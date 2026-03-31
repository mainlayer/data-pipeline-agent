# data-pipeline-agent

![CI](https://github.com/mainlayer/data-pipeline-agent/actions/workflows/ci.yml/badge.svg)
![License](https://img.shields.io/badge/license-MIT-blue.svg)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)

**Data pipeline agent with per-run Mainlayer billing — define pipelines in YAML, pay per execution.**

## Why Mainlayer?

With Mainlayer, each pipeline run is gated behind a single payment check. No subscription management, no complex metering — users pay per run, and you get paid automatically. Perfect for data processing APIs sold as a service.

## Installation

```bash
pip install mainlayer
```

## Quickstart

```bash
git clone https://github.com/mainlayer/data-pipeline-agent
cd data-pipeline-agent
pip install -e ".[dev]"

export MAINLAYER_API_KEY=your_api_key
export MAINLAYER_PAYMENT_TOKEN=your_payment_token

python examples/csv_pipeline.py
```

Define a pipeline in YAML and run it:

```python
from pipeline import load_pipeline
from executor import PipelineExecutor

pipeline = load_pipeline("my_pipeline.yaml")
executor = PipelineExecutor()
results = await executor.run(pipeline, payment_token="your-token")
```

## Key Features

- **YAML Pipeline Definitions** — declare steps, dependencies, and params in config files
- **Mainlayer Per-Run Billing** — each execution is payment-verified before it starts
- **Dependency Resolution** — steps run in dependency order with context passing
- **Result Caching** — SHA-256 keyed file cache avoids redundant computation
- **Built-in Step Types** — `read_csv`, `filter`, `write_csv` included
- **Custom Step Handlers** — register your own step types with a decorator
- **Async Throughout** — asyncio-native, non-blocking execution

## Project Structure

```
data-pipeline-agent/
├── src/
│   ├── pipeline.py    # YAML loader, PipelineConfig, StepConfig dataclasses
│   ├── payment.py     # Mainlayer per-run payment verification
│   └── executor.py    # Execution engine with caching and dependency resolution
├── examples/
│   ├── csv_pipeline.py    # Read → Filter → Write CSV
│   └── etl_pipeline.py    # Extract → Transform → Load with custom handlers
├── tests/
│   └── test_pipeline.py   # Unit tests (all billing calls mocked)
├── .github/workflows/ci.yml
└── pyproject.toml
```

## Pipeline YAML Format

```yaml
name: sales-pipeline
version: "1.0"
description: Filter high-revenue rows from sales data
cache: true
resource_id: res_abc123    # Your Mainlayer resource ID

steps:
  - name: read
    type: read_csv
    params:
      path: data/sales.csv

  - name: filter
    type: filter
    depends_on: [read]
    params:
      column: revenue
      operator: gt       # gt, lt, eq, gte, lte
      value: 1000

  - name: write
    type: write_csv
    depends_on: [filter]
    params:
      path: data/output.csv
```

## Custom Step Types

```python
from executor import PipelineExecutor, StepConfig

@PipelineExecutor.register_handler("my_step")
async def handle_my_step(step: StepConfig, deps: dict, ctx: dict) -> dict:
    # Your logic here
    return {"result": "done"}
```

## Built-in Step Reference

| Type | Description | Required Params |
|------|-------------|-----------------|
| `read_csv` | Read CSV file | `path` |
| `filter` | Filter rows by column value | `column`, `operator`, `value` |
| `write_csv` | Write rows to CSV | `path` |

## Billing Flow

```
executor.run(pipeline, payment_token)
    ↓
[Mainlayer: verify_access(resource_id, payment_token)]
    ↓ authorized?
Yes → execute all steps
No  → raise PaymentError (no execution, no cost to you)
```

## Environment Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `MAINLAYER_API_KEY` | Yes | Your Mainlayer API key |

📚 Full docs at [mainlayer.fr](https://mainlayer.fr)
