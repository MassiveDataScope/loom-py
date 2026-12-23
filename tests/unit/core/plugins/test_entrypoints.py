"""Unit tests for the shared entry-point loader.

These tests pin the public contract of ``loom.core.plugins.entrypoints``:
duplicate-name policies, ``None`` on a miss, the not-found error, the
API-version handshake, how ``InstalledEntryPoints`` groups and extends its
entries, and one read of the installed distributions per group.
"""

from __future__ import annotations

import logging
import re
from importlib.metadata import EntryPoint

import pytest

from loom.core.plugins import entrypoints as entrypoints_module
from loom.core.plugins.entrypoints import (
    ApiVersionMismatchError,
    ApiVersionRequirement,
    DuplicateEntryPointError,
    DuplicatePolicy,
    EntryPointError,
    EntryPointNotFoundError,
    InstalledEntryPoints,
    MissingDependency,
    PluginsEvent,
    PluginsKey,
    list_entry_points,
    load_entry_point,
)
from tests.unit.core.plugins.doubles import (
    BOOL_DECLARED,
    ELSEWHERE,
    ELSEWHERE_GROUP,
    GROUP,
    NAME,
    OTHER,
    SUPPORTED,
    UNDECLARED,
    UNSUPPORTED,
    ZETA,
    SupportedEngine,
    UndeclaredEngine,
    UnsupportedEngine,
)

_REQUIREMENT = ApiVersionRequirement(attribute="LOOM_AI_ENGINE_API", supported=frozenset({1}))


class _FakeDist:
    """Minimal stand-in for ``importlib.metadata.Distribution``."""

    def __init__(self, name: str) -> None:
        self.name = name


class _FakeEntryPoint:
    """Minimal stand-in for ``importlib.metadata.EntryPoint``."""

    def __init__(self, name: str, dist_name: str | None, target: object) -> None:
        self.name = name
        self.group = GROUP
        self.dist = None if dist_name is None else _FakeDist(dist_name)
        self._target = target

    def load(self) -> object:
        return self._target


class _FakeEntryPoints:
    """Stand-in for the ``EntryPoints`` collection returned by ``entry_points()``."""

    def __init__(self, entries: tuple[_FakeEntryPoint, ...]) -> None:
        self._entries = entries

    def select(self, *, group: str) -> tuple[_FakeEntryPoint, ...]:
        return tuple(entry for entry in self._entries if entry.group == group)


class _Engine:
    """Loadable target used as the entry-point value."""

    def __init__(self, label: str) -> None:
        self.label = label


class TestSelect:
    @pytest.mark.parametrize(
        "on_duplicate",
        [
            pytest.param("error", id="returns_the_sole_entry_point_when_the_policy_is_error"),
            pytest.param(
                "warn_first", id="returns_the_sole_entry_point_when_the_policy_is_warn_first"
            ),
        ],
    )
    def test_returns_the_sole_entry_point_whatever_the_policy(
        self, on_duplicate: DuplicatePolicy
    ) -> None:
        installed = InstalledEntryPoints([OTHER, SUPPORTED])

        assert installed.select(GROUP, NAME, on_duplicate=on_duplicate) is SUPPORTED

    @pytest.mark.parametrize(
        "entries",
        [
            pytest.param([OTHER], id="no_entry_point_has_the_name"),
            pytest.param([], id="the_group_is_empty"),
            pytest.param([ELSEWHERE], id="the_name_is_registered_in_another_group"),
        ],
    )
    def test_returns_none_when(self, entries: list[EntryPoint]) -> None:
        installed = InstalledEntryPoints(entries)

        assert installed.select(GROUP, NAME, on_duplicate="error") is None

    def test_keeps_the_first_registration_when_the_policy_is_warn_first(
        self, claimed_twice: InstalledEntryPoints
    ) -> None:
        selected = claimed_twice.select(GROUP, NAME, on_duplicate="warn_first")

        assert selected == SUPPORTED

    def test_warns_once_naming_the_group_the_entry_point_and_every_distribution(
        self, claimed_twice: InstalledEntryPoints, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger=entrypoints_module.__name__):
            claimed_twice.select(GROUP, NAME, on_duplicate="warn_first")

        assert [
            (
                record.levelno,
                record.msg,
                record.__dict__[PluginsKey.GROUP],
                record.__dict__[PluginsKey.ENTRY_POINT],
                record.__dict__[PluginsKey.DISTRIBUTIONS],
            )
            for record in caplog.records
        ] == [
            (
                logging.WARNING,
                PluginsEvent.ENTRY_POINT_DUPLICATED,
                GROUP,
                NAME,
                ["loom-engine-alpha", "loom-engine-beta"],
            )
        ]

    def test_emits_no_warning_when_there_are_no_duplicates(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        installed = InstalledEntryPoints([SUPPORTED])

        with caplog.at_level(logging.WARNING, logger=entrypoints_module.__name__):
            installed.select(GROUP, NAME, on_duplicate="warn_first")

        assert caplog.records == []

    def test_rejects_a_duplicate_naming_every_distribution_when_the_policy_is_error(
        self, claimed_twice: InstalledEntryPoints
    ) -> None:
        message = (
            "Entry point 'pydantic-ai' in group 'loom.ai.engines' is registered by several "
            "distributions: loom-engine-alpha, loom-engine-beta."
        )

        with pytest.raises(DuplicateEntryPointError, match=re.escape(message)):
            claimed_twice.select(GROUP, NAME, on_duplicate="error")

    def test_duplicate_error_carries_the_group_the_name_and_the_distributions_in_order(
        self, claimed_twice: InstalledEntryPoints
    ) -> None:
        with pytest.raises(DuplicateEntryPointError) as excinfo:
            claimed_twice.select(GROUP, NAME, on_duplicate="error")

        error = excinfo.value
        assert (error.group, error.name, error.distributions) == (
            GROUP,
            NAME,
            ("loom-engine-alpha", "loom-engine-beta"),
        )

    def test_duplicate_error_names_a_distribution_less_entry_point_as_unknown(self) -> None:
        installed = InstalledEntryPoints([SUPPORTED, UNSUPPORTED])

        with pytest.raises(DuplicateEntryPointError) as excinfo:
            installed.select(GROUP, NAME, on_duplicate="error")

        assert excinfo.value.distributions == ("<unknown distribution>", "<unknown distribution>")


class TestLoad:
    def test_returns_the_object_the_entry_point_names(self) -> None:
        installed = InstalledEntryPoints([UNSUPPORTED])

        assert installed.load(GROUP, NAME, on_duplicate="error") is UnsupportedEngine

    def test_returns_the_first_registrations_object_when_the_policy_is_warn_first(
        self, claimed_twice: InstalledEntryPoints
    ) -> None:
        assert claimed_twice.load(GROUP, NAME, on_duplicate="warn_first") is SupportedEngine

    def test_propagates_the_duplicate_error_when_the_policy_is_error(
        self, claimed_twice: InstalledEntryPoints
    ) -> None:
        with pytest.raises(DuplicateEntryPointError):
            claimed_twice.load(GROUP, NAME, on_duplicate="error")

    @pytest.mark.parametrize(
        ("entries", "available"),
        [
            pytest.param([], (), id="nothing_is_registered"),
            pytest.param(
                [ZETA, OTHER, OTHER], ("other-engine", "zeta-engine"), id="others_are_registered"
            ),
        ],
    )
    def test_not_found_error_carries_the_group_the_name_and_the_registered_names(
        self, entries: list[EntryPoint], available: tuple[str, ...]
    ) -> None:
        installed = InstalledEntryPoints(entries)

        with pytest.raises(EntryPointNotFoundError) as excinfo:
            installed.load(GROUP, NAME, on_duplicate="warn_first")

        error = excinfo.value
        assert (error.group, error.name, error.available) == (GROUP, NAME, available)

    def test_not_found_message_names_the_group_the_name_and_the_registered_names(self) -> None:
        installed = InstalledEntryPoints([OTHER])
        message = (
            "No entry point named 'pydantic-ai' registered in group 'loom.ai.engines'. "
            "Available: other-engine."
        )

        with pytest.raises(EntryPointNotFoundError, match=re.escape(message)):
            installed.load(GROUP, NAME, on_duplicate="error")

    def test_returns_the_object_when_its_declared_version_is_supported(self) -> None:
        installed = InstalledEntryPoints([SUPPORTED])

        loaded = installed.load(GROUP, NAME, on_duplicate="error", api_version=_REQUIREMENT)

        assert loaded is SupportedEngine

    @pytest.mark.parametrize(
        "entry",
        [
            pytest.param(UNDECLARED, id="the_version_attribute_is_missing"),
            pytest.param(UNSUPPORTED, id="the_version_is_unsupported"),
            pytest.param(BOOL_DECLARED, id="the_declared_version_is_a_bool"),
        ],
    )
    def test_rejects_the_object_when(self, entry: EntryPoint) -> None:
        installed = InstalledEntryPoints([entry])

        with pytest.raises(ApiVersionMismatchError):
            installed.load(GROUP, NAME, on_duplicate="error", api_version=_REQUIREMENT)

    def test_mismatch_message_names_the_attribute_the_seen_value_and_the_supported_versions(
        self,
    ) -> None:
        installed = InstalledEntryPoints([UNSUPPORTED])
        message = "declares LOOM_AI_ENGINE_API=99, which is not supported. Supported versions: 1."

        with pytest.raises(ApiVersionMismatchError, match=re.escape(message)):
            installed.load(GROUP, NAME, on_duplicate="error", api_version=_REQUIREMENT)


class TestNames:
    @pytest.mark.parametrize(
        ("entries", "names"),
        [
            pytest.param(
                [ZETA, SUPPORTED, UNSUPPORTED],
                ("pydantic-ai", "zeta-engine"),
                id="sorted_and_deduplicated",
            ),
            pytest.param([ELSEWHERE], (), id="empty_for_a_group_with_no_entry_point"),
        ],
    )
    def test_lists_the_names_of_the_group(
        self, entries: list[EntryPoint], names: tuple[str, ...]
    ) -> None:
        assert InstalledEntryPoints(entries).names(GROUP) == names


class TestInGroup:
    @pytest.mark.parametrize(
        ("group", "expected"),
        [
            pytest.param(GROUP, (SUPPORTED, OTHER), id="the_group_in_registration_order"),
            pytest.param(ELSEWHERE_GROUP, (ELSEWHERE,), id="only_the_group_asked_for"),
            pytest.param("loom.stores.plugins", (), id="none_for_a_group_with_no_entry_point"),
        ],
    )
    def test_returns(self, group: str, expected: tuple[EntryPoint, ...]) -> None:
        installed = InstalledEntryPoints([SUPPORTED, ELSEWHERE, OTHER])

        assert installed.in_group(group) == expected


class TestWithEntries:
    @pytest.mark.parametrize(
        ("held", "extras", "expected"),
        [
            pytest.param(
                [SUPPORTED, OTHER],
                (UNSUPPORTED,),
                (UNSUPPORTED, OTHER),
                id="replaces_the_entry_with_the_same_group_and_name_in_its_place",
            ),
            pytest.param(
                [SUPPORTED, OTHER, BOOL_DECLARED],
                (UNSUPPORTED,),
                (UNSUPPORTED, OTHER),
                id="replaces_every_claimant_of_the_same_group_and_name_with_one_entry",
            ),
            pytest.param(
                [SUPPORTED, OTHER],
                (ZETA,),
                (SUPPORTED, OTHER, ZETA),
                id="adds_a_new_name_at_the_end_of_its_group",
            ),
            pytest.param(
                [SUPPORTED, OTHER],
                (ELSEWHERE,),
                (SUPPORTED, OTHER),
                id="keeps_the_entry_of_the_same_name_in_another_group",
            ),
            pytest.param(
                [OTHER],
                (SUPPORTED, UNSUPPORTED),
                (OTHER, UNSUPPORTED),
                id="keeps_the_later_of_two_extras_with_the_same_group_and_name",
            ),
        ],
    )
    def test_holds(
        self,
        held: list[EntryPoint],
        extras: tuple[EntryPoint, ...],
        expected: tuple[EntryPoint, ...],
    ) -> None:
        installed = InstalledEntryPoints(held).with_entries(*extras)

        assert installed.in_group(GROUP) == expected

    def test_keeps_what_was_installed(self) -> None:
        installed = InstalledEntryPoints.read().with_entries(SUPPORTED)

        assert {"dynamodb", "mongo", "none", "sqlalchemy"} <= set(
            installed.names("loom.stores.plugins")
        )

    def test_lists_a_replaced_name_once_and_loads_its_new_target(self) -> None:
        installed = InstalledEntryPoints([SUPPORTED]).with_entries(UNSUPPORTED)

        assert installed.names(GROUP) == ("pydantic-ai",)
        assert installed.load(GROUP, NAME, on_duplicate="error") is UnsupportedEngine

    def test_a_set_built_by_hand_holds_no_plugin_of_loom(self) -> None:
        assert InstalledEntryPoints([SUPPORTED]).names("loom.stores.plugins") == ()


class TestMissingDependency:
    def test_names_the_top_level_module_of_a_missing_submodule(self) -> None:
        error = ModuleNotFoundError(name="acme_gateway.client")

        missing = MissingDependency.from_import_error(error, SUPPORTED)

        assert missing is not None
        assert missing.module == "acme_gateway"

    @pytest.mark.parametrize(
        ("module", "described"),
        [
            ("pymongo", "needs 'pymongo', which is not installed: install loom-kernel[mongo]"),
            (
                "pymongo.errors",
                "needs 'pymongo', which is not installed: install loom-kernel[mongo]",
            ),
            ("boto3", "needs 'boto3', which is not installed: install loom-kernel[aws]"),
            (
                "typing_extensions",
                "needs 'typing_extensions', which is not installed: install loom-kernel[typing]",
            ),
            (
                "fastapi",
                "needs 'fastapi', which is not installed: "
                "install loom-kernel[rest] or loom-kernel[lambda]",
            ),
            ("acme_cache", "needs 'acme_cache', which is not installed"),
        ],
    )
    def test_describes_the_module_and_the_extras_that_install_it(
        self, module: str, described: str, audit_of_the_kernel: EntryPoint
    ) -> None:
        missing = MissingDependency.from_import_error(
            ModuleNotFoundError(name=module), audit_of_the_kernel
        )

        assert missing is not None
        assert missing.describe() == described

    @pytest.mark.parametrize("module", ["loom.stores.mongo.plugin", "loom"])
    def test_a_missing_loom_module_is_no_missing_dependency(self, module: str) -> None:
        error = ModuleNotFoundError(name=module)

        assert MissingDependency.from_import_error(error, SUPPORTED) is None


class TestApiVersionRequirement:
    def test_accepts_an_object_declaring_a_supported_version(self) -> None:
        assert _REQUIREMENT.check(SupportedEngine) is None

    @pytest.mark.parametrize(
        ("plugin", "declared"),
        [
            pytest.param(UnsupportedEngine, 99, id="the_unsupported_value"),
            pytest.param(UndeclaredEngine, None, id="none_when_the_attribute_is_absent"),
        ],
    )
    def test_mismatch_error_carries_the_requirement_and(
        self, plugin: object, declared: int | None
    ) -> None:
        with pytest.raises(ApiVersionMismatchError) as excinfo:
            _REQUIREMENT.check(plugin)

        assert (excinfo.value.declared, excinfo.value.requirement) == (declared, _REQUIREMENT)

    def test_is_immutable(self) -> None:
        with pytest.raises((AttributeError, TypeError)):
            _REQUIREMENT.attribute = "OTHER"  # type: ignore[misc]


class TestErrorHierarchy:
    def test_all_errors_derive_from_entry_point_error(self) -> None:
        assert all(
            issubclass(error, EntryPointError)
            for error in (
                EntryPointNotFoundError,
                DuplicateEntryPointError,
                ApiVersionMismatchError,
            )
        )


class TestReadOncePerGroup:
    def test_reads_the_installed_distributions_once_per_group(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        reads: list[str] = []

        def counted() -> _FakeEntryPoints:
            reads.append("entry_points")
            return _FakeEntryPoints((_FakeEntryPoint(NAME, "loom-engine-alpha", _Engine("a")),))

        monkeypatch.setattr(entrypoints_module, "entry_points", counted)

        for _ in range(3):
            load_entry_point(GROUP, NAME, on_duplicate="error")
        list_entry_points("loom.stores.plugins")

        assert len(reads) == 2
