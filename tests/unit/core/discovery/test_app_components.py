from __future__ import annotations

from typing import Any

import pytest

from loom.core.di.installer import Installer
from loom.core.discovery import AppComponents
from loom.core.job import Job, JobCallback
from loom.core.model import BaseModel
from loom.core.use_case.use_case import UseCase
from loom.testing import make
from tests.unit.core._doubles import RecordEvent, RecordWithoutTable

_CONCRETE = {"execute": lambda self: None, "install": lambda self, container: None}


class TestFromClasses:
    @pytest.mark.parametrize(
        "model", [RecordEvent, RecordWithoutTable], ids=["inherited-table", "none-table"]
    )
    def test_ignores_models_without_their_own_table(self, model: type[BaseModel]) -> None:
        components = AppComponents.from_classes([model])

        assert components.models == ()

    @pytest.mark.parametrize(
        ("first", "second", "field"),
        [
            pytest.param(BaseModel, JobCallback, "models", id="model-callback"),
            pytest.param(UseCase, Job, "use_cases", id="use-case-job"),
            pytest.param(Job, Installer, "jobs", id="job-installer"),
            pytest.param(Installer, JobCallback, "installers", id="installer-callback"),
        ],
    )
    def test_a_class_of_two_kinds_belongs_to_the_first(
        self, first: type[Any], second: type[Any], field: str
    ) -> None:
        both = type("Both", (second, first), {**_CONCRETE, "__tablename__": "both"})

        components = AppComponents.from_classes([both], agent_specs=["agents/*.yaml"])

        expected = {"models": (), "use_cases": (), field: (both,), "classes": (both,)}
        assert components == make(AppComponents, agent_specs=("agents/*.yaml",), **expected)

    def test_keeps_the_given_order_and_groups_a_repeated_class_once(self) -> None:
        beta, alpha = (type(name, (JobCallback,), {}) for name in ("Beta", "Alpha"))

        components = AppComponents.from_classes(iter([beta, alpha, beta, int]))

        assert components.callbacks == (beta, alpha)
        assert components.classes == (beta, alpha, beta, int)
