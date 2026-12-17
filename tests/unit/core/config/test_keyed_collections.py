"""Tests for keyed collections merged by key across ``includes`` and explicit layers."""

from __future__ import annotations

from typing import Protocol

import pytest
from omegaconf import OmegaConf

from loom.core.config import ConfigContext, ConfigError
from loom.core.config.loader import load_config
from tests.helpers.call_counts import CallCounter
from tests.unit.core.config.doubles import YamlTree

KEYED = ("things.items",)

_MAPPING_A = "things:\n  items:\n    alpha: {size: 1}\n"
_MAPPING_B = "things:\n  items:\n    beta: {size: 2}\n"
_MAPPING_A_DUP = "things:\n  items:\n    alpha: {size: 9}\n"
_LIST_A = "things:\n  items:\n    - {name: alpha}\n"
_LIST_B = "things:\n  items:\n    - {name: beta}\n"
_PAIR_INCLUDE = "includes: [a.yaml, b.yaml]\n"


class TestKeyedMappingsMerge:
    @pytest.mark.parametrize(
        ("first", "second", "expected"),
        [
            (_MAPPING_A, _MAPPING_B, {"alpha": {"size": 1}, "beta": {"size": 2}}),
            (_LIST_A, _LIST_B, [{"name": "beta"}]),
        ],
        ids=("mapping-union", "list-replacement"),
    )
    def test_merge_includes_of_one_form(
        self, yaml_tree: YamlTree, first: str, second: str, expected: object
    ) -> None:
        yaml_tree({"a.yaml": first, "b.yaml": second, "root.yaml": _PAIR_INCLUDE})

        cfg = load_config(yaml_tree.path("root.yaml"), keyed_collections=KEYED)

        assert OmegaConf.to_container(cfg, resolve=True) == {"things": {"items": expected}}

    @pytest.mark.parametrize(
        ("layers", "keyed"),
        [(("a.yaml", "b.yaml"), KEYED), (("root.yaml",), ())],
        ids=("explicit-keyed", "included-unkeyed"),
    )
    def test_later_definition_wins(
        self, yaml_tree: YamlTree, layers: tuple[str, ...], keyed: tuple[str, ...]
    ) -> None:
        yaml_tree(
            {
                "a.yaml": _MAPPING_A,
                "b.yaml": _MAPPING_A_DUP,
                "root.yaml": _PAIR_INCLUDE,
            }
        )

        cfg = load_config(*(yaml_tree.path(name) for name in layers), keyed_collections=keyed)

        assert OmegaConf.to_container(cfg, resolve=True) == {
            "things": {"items": {"alpha": {"size": 9}}}
        }

    def test_keyed_path_absent_from_every_layer_is_accepted(self, yaml_tree: YamlTree) -> None:
        yaml_tree({"a.yaml": "x: 1\n", "root.yaml": "includes: [a.yaml]\ny: 2\n"})

        cfg = load_config(yaml_tree.path("root.yaml"), keyed_collections=KEYED)

        assert OmegaConf.to_container(cfg, resolve=True) == {"x": 1, "y": 2}


class _ConfigLoad(Protocol):
    def __call__(self, path: str, /, *, keyed_collections: tuple[str, ...]) -> object: ...


class TestKeyedDuplicateKeys:
    @pytest.mark.parametrize(
        ("root", "nested", "second", "load"),
        [
            ("includes: [a.yaml, c.yaml]\n", "", "c.yaml", load_config),
            ("includes: [a.yaml, b.yaml]\n", "includes: [c.yaml]\n", "c.yaml", load_config),
            ("includes: [a.yaml]\n" + _MAPPING_A_DUP, "", "root.yaml", load_config),
            ("includes: [a.yaml, c.yaml]\n", "", "c.yaml", ConfigContext.from_yaml),
        ],
        ids=("sibling", "nested", "declaring", "context"),
    )
    def test_duplicate_key_names_the_declaring_files(
        self, yaml_tree: YamlTree, root: str, nested: str, second: str, load: _ConfigLoad
    ) -> None:
        yaml_tree(
            {"a.yaml": _MAPPING_A, "b.yaml": nested, "c.yaml": _MAPPING_A_DUP, "root.yaml": root}
        )

        with pytest.raises(ConfigError) as error:
            load(yaml_tree.path("root.yaml"), keyed_collections=KEYED)

        assert str(error.value) == (
            f"things.items['alpha'] is declared in {yaml_tree.path('a.yaml')!r} "
            f"and in {yaml_tree.path(second)!r}"
        )


class TestKeyedListsVersusMappings:
    @pytest.mark.parametrize(
        "layers", [("root.yaml",), ("a.yaml", "b.yaml")], ids=("includes", "explicit")
    )
    def test_mixed_forms_name_both_layers(
        self, yaml_tree: YamlTree, layers: tuple[str, ...]
    ) -> None:
        yaml_tree({"a.yaml": _LIST_A, "b.yaml": _MAPPING_B, "root.yaml": _PAIR_INCLUDE})

        with pytest.raises(ConfigError) as error:
            load_config(*(yaml_tree.path(name) for name in layers), keyed_collections=KEYED)

        assert str(error.value) == (
            f"things.items is a list in {yaml_tree.path('a.yaml')!r} and a mapping in "
            f"{yaml_tree.path('b.yaml')!r}; use one form within a composition"
        )


class TestKeyedPathsThatCannotBeSelected:
    @pytest.mark.parametrize(
        ("document", "detail"),
        [
            ("things:\n  - 1\n", "Index 'items' (str) is not an int"),
            (
                "things:\n  items: ${oc.env:LOOM_TEST_KEYED_MISSING}\n",
                "KeyError raised while resolving interpolation: "
                "\"Environment variable 'LOOM_TEST_KEYED_MISSING' not found\"",
            ),
        ],
        ids=("list-parent", "missing-env"),
    )
    def test_invalid_keyed_path_names_the_file_and_cause(
        self, yaml_tree: YamlTree, monkeypatch: pytest.MonkeyPatch, document: str, detail: str
    ) -> None:
        monkeypatch.delenv("LOOM_TEST_KEYED_MISSING", raising=False)
        yaml_tree({"root.yaml": document})
        root = yaml_tree.path("root.yaml")

        with pytest.raises(ConfigError) as error:
            load_config(root, keyed_collections=KEYED)

        assert str(error.value) == (
            f"Cannot read keyed collection 'things.items' in {root!r}: {detail}\n"
            "    full_key: things.items\n    object_type=dict"
        )


_DIAMOND_RESULT = {
    "things": {"items": {"alpha": {"size": 1}, "beta": {"size": 2}, "gamma": {"size": 3}}}
}


class TestDiamondKeyedIncludes:
    @pytest.mark.parametrize("keyed", (KEYED, ()), ids=("keyed", "unkeyed"))
    def test_diamond_merges_each_declaration(
        self, yaml_tree: YamlTree, diamond_files: dict[str, str], keyed: tuple[str, ...]
    ) -> None:
        yaml_tree(diamond_files)

        cfg = load_config(yaml_tree.path("root.yaml"), keyed_collections=keyed)

        assert OmegaConf.to_container(cfg, resolve=True) == _DIAMOND_RESULT

    def test_diamond_reads_the_shared_file_once(
        self, diamond_reads: tuple[str, str, CallCounter]
    ) -> None:
        root, shared, reads = diamond_reads

        with reads:
            load_config(root, keyed_collections=KEYED)

        assert reads.receivers.count(shared) == 1

    def test_diamond_include_still_reports_a_duplicate_from_another_file(
        self, yaml_tree: YamlTree, diamond_files: dict[str, str]
    ) -> None:
        yaml_tree({**diamond_files, "tables/extra.yaml": _MAPPING_A_DUP})

        with pytest.raises(ConfigError) as error:
            load_config(yaml_tree.path("root.yaml"), keyed_collections=KEYED)

        assert str(error.value) == (
            f"things.items['alpha'] is declared in {yaml_tree.path('common.yaml')!r} "
            f"and in {yaml_tree.path('tables/extra.yaml')!r}"
        )

    def test_circular_include_with_keyed_collections_still_raises(
        self, yaml_tree: YamlTree
    ) -> None:
        yaml_tree(
            {
                "a.yaml": "includes: [b.yaml]\n" + _MAPPING_A,
                "b.yaml": "includes: [a.yaml]\n" + _MAPPING_B,
            },
        )

        with pytest.raises(ConfigError) as error:
            load_config(yaml_tree.path("a.yaml"), keyed_collections=KEYED)

        assert str(error.value) == (
            f"Circular include detected: {yaml_tree.path('a.yaml')!r} is already being loaded. "
            f"(included from {yaml_tree.path('b.yaml')!r}) "
            f"(included from {yaml_tree.path('a.yaml')!r})"
        )
