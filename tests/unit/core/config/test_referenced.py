"""Grammar-aware resolver references in unresolved configuration strings."""

from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from loom.core.config import ConfigError
from loom.core.config._interpolations import referenced_keys
from loom.core.config.resolver import referenced


class TestReferencedPlaceholders:
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            (r"\${secrets:ignored} ${ssm:/live}", {"ssm": ["/live"]}),
            (r"literal \${secrets:ignored} only", {}),
            ("${secrets:/app/db.host}", {"secrets": ["/app/db.host"]}),
            ("${ssm:/app/%ENV%/url}", {"ssm": ["/app/%ENV%/url"]}),
            (
                "${secrets:/a} and ${secrets:/b} and ${ssm:/c}",
                {"secrets": ["/a", "/b"], "ssm": ["/c"]},
            ),
            ("${oc.env:X,${secrets:/fallback}}", {"secrets": ["/fallback"]}),
            ("plain text without placeholders", {}),
            ("${secrets:a,b}", {"secrets": ["a"]}),
            ("before ${secrets: ' /quoted/path ' , other} after", {"secrets": [" /quoted/path "]}),
            ('${ssm:  "/spaced"  }', {"ssm": ["/spaced"]}),
            ("${oc.env:X} ${db.url}", {}),
        ],
    )
    def test_referenced_uses_omegaconf_grammar(
        self, text: str, expected: dict[str, list[str]]
    ) -> None:
        assert referenced(text, {"secrets", "ssm"}) == expected

    @pytest.mark.parametrize(
        "text",
        [
            "${secrets:/path/${oc.env:X}}",
            "${secrets:${ssm:/name}}",
            "${ssm:/first,${oc.env:SECOND}}",
        ],
    )
    def test_referenced_refuses_nested_interpolation(self, text: str) -> None:
        with pytest.raises(ConfigError, match="nests a placeholder in a (secrets|ssm) key"):
            referenced(text, {"secrets", "ssm"})

    def test_the_grammar_entry_points_loom_relies_on_exist(self) -> None:
        """An omegaconf upgrade that moves the parser fails here, not in a deploy."""
        from omegaconf.grammar.gen.OmegaConfGrammarParser import OmegaConfGrammarParser
        from omegaconf.grammar_parser import parse
        from omegaconf.grammar_visitor import GrammarVisitor

        tree = parse("${secrets:/x}", parser_rule="configValue")
        assert hasattr(OmegaConfGrammarParser, "InterpolationResolverContext")
        assert hasattr(OmegaConfGrammarParser, "InterpolationContext")
        assert callable(GrammarVisitor(lambda _k, _m: None, lambda **_: None, None).visitElement)
        assert tree.getChildCount() > 0


class TestReferencedKeys:
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("plain", []),
            (r"\${a.b}", []),
            ("${a.b}/x ${c}", [("a", "b"), ("c",)]),
            ("${a[b].c}", [("a", "b", "c")]),
            ("${[a][b]}", [("a", "b")]),
            ("${.host}", [("stores", "reports", "host")]),
            ("${..default.url}", [("stores", "default", "url")]),
            ("${oc.env:X,${a.b}}", [("a", "b")]),
            ("${oc.select:a.b,none}", [("a", "b")]),
            ("${oc.select:' a.b'}", [(" a", "b")]),
            ("${oc.dict.values:a.b}", [("a", "b")]),
            ("${ssm:/a.b}", []),
        ],
    )
    def test_every_copied_key_is_an_absolute_path(
        self, text: str, expected: list[tuple[str, ...]]
    ) -> None:
        assert list(referenced_keys(text, ("stores", "reports", "url"))) == expected

    @pytest.mark.parametrize("text", ["${oc.select:${target}}", "${${section}.url}"])
    def test_a_section_named_by_a_placeholder_is_refused(self, text: str) -> None:
        with pytest.raises(ConfigError, match="names the section it copies with a placeholder"):
            list(referenced_keys(text, ("copy",)))

    def test_a_resolver_named_by_a_placeholder_is_refused(self) -> None:
        with pytest.raises(ConfigError, match="copy names its resolver with a placeholder"):
            list(referenced_keys("${${which}:secrets.private.value}", ("copy",)))


_names = st.text(alphabet="abcdefghijklmnopqrstuvwxyz", min_size=1, max_size=12).map(
    "key_{}".format
)


class TestReferencedProperties:
    @given(keys=st.lists(_names, max_size=8))
    def test_selected_references_keep_order_and_duplicates(self, keys: list[str]) -> None:
        text = " ".join(f"${{secrets:{key}}}" for key in keys)

        assert referenced(text, {"secrets"}) == ({"secrets": keys} if keys else {})
