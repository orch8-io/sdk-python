"""Decode every recorded engine response in ``tests/golden/responses``.

The fixtures are produced by the engine's ``golden_responses`` API test (copied
from ``contracts/golden/responses``), so they are real serializer output, not
hand-written bodies. Each is decoded into the SDK's model, then re-decoded after
mutating it the way a newer engine would: every enum-valued field becomes
``"__future__"`` and an unknown field is added. Decoding must keep working both
times.
"""
from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest

from orch8.jobs import Job
from orch8.types import CreateInstanceResponse, SequenceDefinition, TaskInstance

GOLDEN = Path(__file__).parent / "golden" / "responses"

# fixture name -> decoder
DECODERS: dict[str, Any] = {
    "get_sequence": SequenceDefinition.model_validate,
    "create_instance": CreateInstanceResponse.model_validate,
    "get_instance": TaskInstance.model_validate,
    "list_instances": lambda body: [TaskInstance.model_validate(i) for i in body["items"]],
    "enqueue_job": Job.model_validate,
    "get_job": Job.model_validate,
}
# Endpoints with no typed model in this SDK (callers get the raw dict).
UNMODELLED = {"task_stats"}
ENUM_KEYS = {"priority", "state", "status"}


def _mutate(value: Any, key: str | None = None) -> Any:
    if isinstance(value, dict):
        out = {k: _mutate(v, k) for k, v in value.items()}
        out["__unknown_field__"] = {"added": "by a newer engine"}
        return out
    if isinstance(value, list):
        return [_mutate(v, key) for v in value]
    if isinstance(value, str) and key in ENUM_KEYS:
        return "__future__"
    return value


def test_every_fixture_is_covered() -> None:
    names = {p.stem for p in GOLDEN.glob("*.json")}
    assert names, "golden corpus is empty"
    assert names == set(DECODERS) | UNMODELLED, "fixture/decoder mismatch"


@pytest.mark.parametrize("name", sorted(DECODERS))
def test_decodes_real_engine_response(name: str) -> None:
    body = json.loads((GOLDEN / f"{name}.json").read_text())
    DECODERS[name](copy.deepcopy(body))


@pytest.mark.parametrize("name", sorted(DECODERS))
def test_decodes_future_variants_and_unknown_fields(name: str) -> None:
    body = json.loads((GOLDEN / f"{name}.json").read_text())
    DECODERS[name](_mutate(body))


def test_instance_priority_is_the_engine_string() -> None:
    body = json.loads((GOLDEN / "get_instance.json").read_text())
    assert TaskInstance.model_validate(body).priority == "High"
