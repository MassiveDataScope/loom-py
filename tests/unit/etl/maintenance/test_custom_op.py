"""A custom maintenance op runs through the runner with public imports only."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import ClassVar

from loom.etl.maintenance import (
    DeltaTableMaintainer,
    MaintainSchema,
    MaintainTable,
    MaintenanceRunner,
    MaintenanceSpec,
    MaintenanceStep,
    OperationDeclaration,
    OpSpec,
    OptimizeResult,
    VacuumSpec,
)
from loom.etl.storage import PathLocation, StorageConfig
from tests.unit.etl.maintenance.conftest import StubMaintainer


@dataclass
class _TaggedResult(OptimizeResult):
    uri: str = ""


@dataclass(frozen=True)
class _TagSpec:
    name: ClassVar[str] = "tag"

    def execute(self, maintainer: DeltaTableMaintainer, location: PathLocation) -> _TaggedResult:
        _ = maintainer
        return _TaggedResult(uri=location.uri)


class _Tagged:
    def __init__(self, inner: OperationDeclaration) -> None:
        self._inner = inner

    def resolve(self, config: StorageConfig) -> list[MaintenanceSpec]:
        return [replace(spec, ops=(*spec.ops, _TagSpec())) for spec in self._inner.resolve(config)]


class TestCustomMaintenanceOp:
    def test_the_custom_op_runs_after_the_declared_ones(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig
    ) -> None:
        class Nightly(MaintenanceStep[None]):
            operations = [_Tagged(MaintainTable("raw.events").vacuum(dry_run=False))]

        report = MaintenanceRunner(stub_maintainer, routed_config).run(Nightly)

        (result,) = report.results
        assert list(result.op_results) == ["vacuum", "tag"]
        tagged = result.op_results["tag"]
        assert isinstance(tagged, _TaggedResult)
        assert tagged.uri.endswith("raw/events")
        assert stub_maintainer.vacuum_calls[0]["spec"] == VacuumSpec(dry_run=False)

    def test_the_custom_op_reaches_every_table_of_a_schema(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig
    ) -> None:
        class Nightly(MaintenanceStep[None]):
            operations = [_Tagged(MaintainSchema("raw").compact())]

        report = MaintenanceRunner(stub_maintainer, routed_config).run(Nightly)

        assert sorted(r.table_ref for r in report.results) == ["raw.events", "raw.snapshots"]
        assert all("tag" in r.op_results for r in report.results)

    def test_the_compiled_specs_satisfy_the_public_protocols(
        self, routed_config: StorageConfig
    ) -> None:
        (spec,) = MaintainTable("raw.events").vacuum().resolve(routed_config)

        assert spec == MaintenanceSpec(table_ref="raw.events", ops=(VacuumSpec(),))
        assert isinstance(_Tagged(MaintainTable("raw.events")), OperationDeclaration)
        assert all(isinstance(op, OpSpec) for op in (*spec.ops, _TagSpec()))
