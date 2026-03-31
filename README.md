# Data Pipeline Agent — Mainlayer

[![CI](https://github.com/mainlayer/data-pipeline-agent/actions/workflows/ci.yml/badge.svg)](https://github.com/mainlayer/data-pipeline-agent/actions)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue)](https://python.org)

Serverless data pipeline engine with per-execution billing via Mainlayer. Define pipelines in YAML, pay per run. Perfect for data processing APIs, ETL services, and analytics backends.

**Why Mainlayer?** Each pipeline run is payment-gated at execution time. No subscription management, no complex metering — users pay per run, you get paid instantly. Costs are transparent, fraud-free, and automated.

## Quick Start

### Installation

```bash
git clone https://github.com/mainlayer/data-pipeline-agent
cd data-pipeline-agent
pip install -e ".[dev]"
```

### Development (No API Key Required)

```bash
# Run example pipeline without Mainlayer integration
python examples/csv_pipeline.py
```

### Production (With Mainlayer API Key)

```bash
export MAINLAYER_API_KEY=sk_test_...
export MAINLAYER_RESOURCE_ID=res_abc123

python examples/csv_pipeline.py
```

### Basic Usage

```python
import asyncio
from src.pipeline import load_pipeline
from src.executor import PipelineExecutor

async def main():
    # Load pipeline from YAML
    pipeline = load_pipeline("pipelines/sales_etl.yaml")

    # Create executor with caching
    executor = PipelineExecutor(cache_dir=".cache")

    # Run with payment verification
    results = await executor.run(
        pipeline,
        payment_token="tok_user_abc123"
    )

    print(f"Processed {len(results)} steps")
    print(f"Output: {results['write']}")

asyncio.run(main())
```

## Key Features

- **Declarative YAML Pipelines** — Define steps, dependencies, and parameters in config files
- **Per-Run Billing** — Payment verified at execution start via Mainlayer
- **Smart Dependency Resolution** — Automatic topological sort, parallel-safe
- **Result Caching** — SHA-256 keyed file cache eliminates redundant computation
- **Built-in Step Types** — `read_csv`, `filter`, `transform`, `write_csv`, `aggregate`
- **Custom Step Handlers** — Extend with decorators, pass context between steps
- **Async-Native** — Fully asynchronous, non-blocking I/O throughout
- **Error Handling** — Clear error messages with step name and context
- **Resource Limits** — Configurable max file size, row count, and timeout

## Project Structure

```
data-pipeline-agent/
├── src/
│   ├── pipeline.py         # Pipeline loader, validation, config dataclasses
│   ├── executor.py         # Execution engine, dependency resolution, caching
│   ├── payment.py          # Mainlayer API integration for per-run billing
│   └── builtin_handlers.py # Built-in step types (read_csv, filter, etc.)
├── examples/
│   ├── csv_pipeline.py         # Simple CSV read → filter → write
│   ├── etl_pipeline.py         # Multi-step ETL with custom handlers
│   ├── aggregate_pipeline.yaml # Complex pipeline definition
│   └── pipelines/
│       ├── sales_etl.yaml
│       └── data_clean.yaml
├── tests/
│   ├── test_pipeline.py    # Pipeline loading and validation
│   ├── test_executor.py    # Execution, caching, dependencies
│   └── test_payment.py     # Billing integration (mocked)
├── .github/workflows/ci.yml
└── pyproject.toml
```

## Pipeline YAML Format

### Minimal Example

```yaml
name: sales-pipeline
version: "1.0"
description: Filter high-revenue transactions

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
      operator: gte
      value: 1000

  - name: write
    type: write_csv
    depends_on: [filter]
    params:
      path: data/output.csv
```

### Full Example with Resource ID

```yaml
name: customer-analytics-etl
version: "2.0"
description: Extract, transform, and load customer data for analytics
cache: true
resource_id: res_customer_etl_001  # Mainlayer resource ID for billing

steps:
  - name: read_raw
    type: read_csv
    params:
      path: data/raw/customers.csv
      encoding: utf-8

  - name: clean_nulls
    type: filter
    depends_on: [read_raw]
    params:
      column: email
      operator: neq
      value: ""

  - name: deduplicate
    type: aggregate
    depends_on: [clean_nulls]
    params:
      group_by: email
      keep: first

  - name: transform
    type: transform
    depends_on: [deduplicate]
    params:
      mappings:
        created_at: "str_to_date"
        revenue: "int"

  - name: export
    type: write_csv
    depends_on: [transform]
    params:
      path: data/processed/customers.csv
      include_columns: [email, name, revenue, created_at]
```

## Built-in Step Types

| Type | Description | Required Params | Optional Params |
|------|-------------|-----------------|-----------------|
| `read_csv` | Read CSV file into rows | `path` | `encoding`, `delimiter`, `skip_rows` |
| `filter` | Filter rows by condition | `column`, `operator`, `value` | `keep_nulls` |
| `aggregate` | Group and aggregate rows | `group_by` | `keep`, `agg_functions` |
| `transform` | Apply transformations | `mappings` | — |
| `write_csv` | Write rows to CSV | `path` | `encoding`, `include_columns` |
| `join` | Join two step outputs | `left_step`, `right_step`, `on` | `how` (inner, left, right) |

### Supported Operators

For `filter` steps:

| Operator | Meaning | Example |
|----------|---------|---------|
| `eq` | Equals | `operator: eq, value: 100` |
| `neq` | Not equals | `operator: neq, value: ""` |
| `gt` | Greater than | `operator: gt, value: 1000` |
| `gte` | Greater than or equal | `operator: gte, value: 500` |
| `lt` | Less than | `operator: lt, value: 100` |
| `lte` | Less than or equal | `operator: lte, value: 50` |
| `contains` | String contains | `operator: contains, value: "@domain.com"` |
| `in` | In list | `operator: in, value: ["CA", "NY", "TX"]` |
| `between` | Numeric range | `operator: between, value: [0, 1000]` |

## Custom Step Handlers

Extend the pipeline with custom logic:

```python
from src.executor import PipelineExecutor, StepConfig

# Register a custom step type
@PipelineExecutor.register_handler("my_custom_step")
async def handle_custom_step(step: StepConfig, deps: dict, ctx: dict) -> dict:
    """
    Process data with custom logic.

    Args:
        step: The current step config
        deps: Dict of upstream step results (keyed by depends_on names)
        ctx: Full pipeline context

    Returns:
        Dict of results to be passed to downstream steps
    """
    # deps contains outputs of steps listed in depends_on
    input_data = deps.get("previous_step_name", [])

    # Your logic here
    output_data = [row for row in input_data if custom_filter(row)]

    return {
        "rows": output_data,
        "count": len(output_data),
        "status": "success"
    }
```

## Execution Flow

```
executor.run(pipeline, payment_token)
    ↓
[Mainlayer: verify_access(resource_id, payment_token)]
    ↓ authorized?
No  → Raise PaymentError (no execution, no cost)
    ↓
Yes → Sort steps by dependency
    ↓
For each step:
    ↓
    Check cache with sha256(step_name + params)
    ↓ Cache HIT?
    Yes → Use cached result, skip execution
    ↓ Cache MISS?
    Yes → Execute step, store result in cache
    ↓
Return {step_name: result} for all steps
```

## Error Handling

### Payment Errors

```python
from src.payment import PaymentError

try:
    results = await executor.run(pipeline, token)
except PaymentError as e:
    print(f"Payment failed: {e.resource_id}")
    print("User does not have sufficient credits")
```

### Execution Errors

```python
try:
    results = await executor.run(pipeline, token)
except Exception as e:
    print(f"Pipeline failed at step: {e.step_name}")
    print(f"Error: {e.message}")
    # Re-run with different token or parameters
```

## Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `MAINLAYER_API_KEY` | Yes* | — | Mainlayer API key (dev mode if unset) |
| `MAINLAYER_API_URL` | No | https://api.mainlayer.fr | Mainlayer API endpoint |
| `MAINLAYER_RESOURCE_ID` | No | — | Default resource ID for billing |
| `PIPELINE_CACHE_DIR` | No | .pipeline_cache | Result cache directory |
| `LOG_LEVEL` | No | INFO | Logging level (DEBUG, INFO, WARNING, ERROR) |
| `MAX_FILE_SIZE_MB` | No | 100 | Max file size to process |
| `REQUEST_TIMEOUT` | No | 30 | API request timeout (seconds) |

*Required for production; optional in development.

## Performance

### Caching Benefits

Results are cached per step using SHA-256 keys. Re-running the same pipeline with identical parameters reuses cached results:

```bash
# First run: 5 seconds (all steps executed)
python examples/csv_pipeline.py

# Second run: 0.1 seconds (all results cached)
python examples/csv_pipeline.py
```

### Typical Throughput

| Operation | Latency | Notes |
|-----------|---------|-------|
| read_csv (10k rows) | 50ms | File I/O |
| filter (10k rows) | 20ms | In-memory |
| write_csv (10k rows) | 40ms | File I/O |
| Cache lookup | 1ms | SHA-256 key match |
| Payment verification | 200ms | Mainlayer API call |

## Testing

```bash
# Run all tests
pytest tests/ -v

# Run specific test
pytest tests/test_executor.py::test_caching -v

# With coverage
pytest tests/ --cov=src --cov-report=html
```

## Production Deployment

### Docker

```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY . .
RUN pip install -e .

# Mount volume for pipeline definitions
VOLUME ["/pipelines", "/data"]

CMD ["python", "-m", "examples.csv_pipeline"]
```

### Environment Setup

```bash
export MAINLAYER_API_KEY=sk_prod_...
export MAINLAYER_RESOURCE_ID=res_prod_etl_001
export PIPELINE_CACHE_DIR=/var/cache/pipelines
export LOG_LEVEL=INFO
```

### Monitoring

```python
import time
start = time.monotonic()
results = await executor.run(pipeline, token)
elapsed = time.monotonic() - start

print(f"Pipeline {pipeline.name} completed in {elapsed:.2f}s")
for step_name, result in results.items():
    print(f"  {step_name}: {result.get('count', 0)} rows")
```

## Support

- **Docs**: https://docs.mainlayer.fr
- **API**: https://api.mainlayer.fr
- **Dashboard**: https://dashboard.mainlayer.fr
- **Issues**: https://github.com/mainlayer/data-pipeline-agent/issues
