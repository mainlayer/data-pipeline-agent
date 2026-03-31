"""
Tests for pipeline.py and executor.py — all Mainlayer calls are mocked.
"""
import sys
import os
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from pipeline import (
    load_pipeline_from_dict,
    PipelineConfig,
    StepConfig,
    _validate_pipeline_schema,
)


# --- Pipeline loader tests ---

def test_load_pipeline_from_dict_basic():
    data = {
        "name": "test-pipeline",
        "version": "1.0",
        "description": "A test",
        "steps": [
            {"name": "step1", "type": "read_csv", "params": {"path": "data.csv"}},
            {"name": "step2", "type": "filter", "depends_on": ["step1"],
             "params": {"column": "x", "operator": "gt", "value": 10}},
        ],
    }
    pipeline = load_pipeline_from_dict(data)
    assert isinstance(pipeline, PipelineConfig)
    assert pipeline.name == "test-pipeline"
    assert len(pipeline.steps) == 2
    assert pipeline.steps[0].type == "read_csv"
    assert pipeline.steps[1].depends_on == ["step1"]


def test_load_pipeline_sets_defaults():
    data = {"name": "minimal", "steps": [{"name": "s1", "type": "noop"}]}
    pipeline = load_pipeline_from_dict(data)
    assert pipeline.cache is True
    assert pipeline.resource_id is None
    assert pipeline.version == "1.0"


def test_validate_pipeline_schema_missing_name():
    with pytest.raises(ValueError, match="name"):
        _validate_pipeline_schema({"steps": []})


def test_validate_pipeline_schema_missing_steps():
    with pytest.raises(ValueError, match="steps"):
        _validate_pipeline_schema({"name": "pipeline"})


def test_validate_pipeline_schema_step_missing_type():
    with pytest.raises(ValueError, match="type"):
        _validate_pipeline_schema({
            "name": "p",
            "steps": [{"name": "s1"}],
        })


def test_validate_pipeline_schema_step_missing_name():
    with pytest.raises(ValueError, match="name"):
        _validate_pipeline_schema({
            "name": "p",
            "steps": [{"type": "read_csv"}],
        })


def test_load_pipeline_from_file_not_found():
    from pipeline import load_pipeline
    with pytest.raises(FileNotFoundError):
        load_pipeline("/nonexistent/path/pipeline.yaml")


# --- Executor tests ---

@pytest.fixture
def mock_payment_authorized():
    with patch("executor.verify_payment", new_callable=AsyncMock) as mock:
        mock.return_value = True
        yield mock


@pytest.fixture
def mock_payment_denied():
    with patch("executor.verify_payment", new_callable=AsyncMock) as mock:
        mock.return_value = False
        yield mock


@pytest.fixture
def simple_pipeline() -> PipelineConfig:
    return load_pipeline_from_dict({
        "name": "test",
        "version": "1.0",
        "steps": [
            {"name": "step_a", "type": "noop", "params": {"key": "val"}},
        ],
        "cache": False,
        "resource_id": "res_test",
    })


@pytest.mark.asyncio
async def test_executor_runs_pipeline_when_authorized(
    mock_payment_authorized, simple_pipeline
):
    from executor import PipelineExecutor
    executor = PipelineExecutor(cache_dir="/tmp/.test_cache")
    results = await executor.run(simple_pipeline, "good-token")
    assert "step_a" in results
    mock_payment_authorized.assert_awaited_once_with("res_test", "good-token")


@pytest.mark.asyncio
async def test_executor_raises_payment_error_when_denied(
    mock_payment_denied, simple_pipeline
):
    from executor import PipelineExecutor
    from payment import PaymentError
    executor = PipelineExecutor(cache_dir="/tmp/.test_cache")
    with pytest.raises(PaymentError):
        await executor.run(simple_pipeline, "bad-token")


@pytest.mark.asyncio
async def test_executor_caches_step_results(mock_payment_authorized):
    from executor import PipelineExecutor
    pipeline = load_pipeline_from_dict({
        "name": "cache-test",
        "steps": [{"name": "s1", "type": "noop", "params": {"x": 1}}],
        "cache": True,
        "resource_id": "res_cache",
    })
    executor = PipelineExecutor(cache_dir="/tmp/.test_cache_exec")

    # Run twice — second run should hit cache
    results1 = await executor.run(pipeline, "token")
    results2 = await executor.run(pipeline, "token")

    # Payment is still called both times (authorization is per-run)
    assert mock_payment_authorized.await_count == 2
    # Results should be equal
    assert results1 == results2


@pytest.mark.asyncio
async def test_executor_filter_step(mock_payment_authorized):
    from executor import PipelineExecutor
    pipeline = load_pipeline_from_dict({
        "name": "filter-test",
        "steps": [
            {"name": "data", "type": "read_csv", "params": {"path": "/nonexistent.csv"}},
            {"name": "filtered", "type": "filter",
             "depends_on": ["data"],
             "params": {"column": "revenue", "operator": "gt", "value": 1000}},
        ],
        "cache": False,
        "resource_id": "res_filter",
    })
    executor = PipelineExecutor(cache_dir="/tmp/.test_cache_filter")
    results = await executor.run(pipeline, "token")

    # CSV read will fail gracefully (file not found), filter on empty data
    assert "filtered" in results
    assert results["filtered"]["rows"] == 0


# --- Payment module tests ---

@pytest.mark.asyncio
async def test_verify_payment_authorized():
    mock_client = MagicMock()
    mock_result = MagicMock()
    mock_result.authorized = True
    mock_client.resources.verify_access = AsyncMock(return_value=mock_result)

    with patch("payment.get_client", return_value=mock_client):
        from payment import verify_payment
        assert await verify_payment("res_123", "token_abc") is True


@pytest.mark.asyncio
async def test_verify_payment_empty_inputs():
    from payment import verify_payment
    assert await verify_payment("", "token") is False
    assert await verify_payment("res", "") is False


@pytest.mark.asyncio
async def test_verify_payment_exception_returns_false():
    mock_client = MagicMock()
    mock_client.resources.verify_access = AsyncMock(side_effect=Exception("API down"))

    with patch("payment.get_client", return_value=mock_client):
        from payment import verify_payment
        assert await verify_payment("res_123", "token") is False
