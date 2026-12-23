from __future__ import annotations

from dataclasses import fields
from pathlib import Path

import pytest

from research_store.foundation.code_version import ALLOW_UNCOMMITTED_ENV
from research_store.foundation.models import (
    BaselineSpec,
    DatasetKind,
    DatasetSpec,
    Registry,
    StorageModel,
    TemporalKind,
    VariableSpec,
)
from research_store.foundation.paths import StorePaths


@pytest.fixture(autouse=True)
def allow_uncommitted_code(monkeypatch) -> None:
    """Tests write throwaway stores from a working tree that is often dirty.

    tests/test_code_version.py removes this to test the refusal itself.
    """

    monkeypatch.setenv(ALLOW_UNCOMMITTED_ENV, "1")


@pytest.fixture
def synthetic_baseline() -> BaselineSpec:
    """The record a ready dataset must have; its wording is of no interest here."""

    return BaselineSpec(*["Nothing: synthetic data."] * len(fields(BaselineSpec)))


@pytest.fixture
def wide_spec(synthetic_baseline) -> DatasetSpec:
    return DatasetSpec(
        dataset_id="test_sensor",
        description="Synthetic dense sensor fixture",
        kind=DatasetKind.EXTERNAL,
        producer="synthetic",
        storage_model=StorageModel.WIDE,
        temporal_kind=TemporalKind.INTERVAL,
        native_frequency="10 minutes",
        source_timezone="UTC",
        timestamp_semantics="interval_start",
        variables=(
            VariableSpec("power", "active power", "kW", quality_field="power_quality"),
            VariableSpec("wind_speed", "wind speed", "m/s"),
        ),
        entity_buckets=8,
        baseline=synthetic_baseline,
    )


@pytest.fixture
def long_spec(synthetic_baseline) -> DatasetSpec:
    return DatasetSpec(
        dataset_id="test_long",
        description="Synthetic sparse fixture",
        kind=DatasetKind.EXTERNAL,
        producer="synthetic",
        storage_model=StorageModel.LONG,
        temporal_kind=TemporalKind.INTERVAL,
        native_frequency="1 hour",
        source_timezone="UTC",
        timestamp_semantics="interval_start",
        variables=(
            VariableSpec("rain", "precipitation amount", "mm"),
            VariableSpec("temperature", "air temperature", "degC"),
        ),
        entity_buckets=8,
        baseline=synthetic_baseline,
    )


@pytest.fixture
def registry(wide_spec, long_spec) -> Registry:
    return Registry([wide_spec, long_spec])


@pytest.fixture
def store_paths(tmp_path: Path) -> StorePaths:
    return StorePaths(tmp_path / "store")
