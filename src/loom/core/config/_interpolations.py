"""The placeholders of a configuration string, read by OmegaConf's own grammar.

This module is the one place loom touches the generated ANTLR parser behind
OmegaConf (``omegaconf.grammar``; written against omegaconf 2.3). It reads a
string the way the loader would, without resolving anything, so a
configuration file can be checked before any of its values resolves.
``tests/unit/core/config/test_referenced.py`` pins every grammar path loom
relies on; an omegaconf upgrade that moves the parser fails there.
"""

from __future__ import annotations

from collections.abc import Collection, Iterator
from dataclasses import dataclass
from typing import Any, Final

from loom.core.config.errors import ConfigError
from loom.core.config.keys import INTERPOLATION

_KEY_RESOLVERS: Final = frozenset({"oc.select", "oc.deprecated", "oc.dict.values"})
"""OmegaConf's own resolvers that return the value of the key they are given."""


@dataclass(frozen=True, slots=True)
class ResolverCall:
    """One ``${name:arguments}`` of a configuration string, as written.

    Args:
        name: The resolver's name, a placeholder in it kept as written.
        arguments: Each argument as the resolver would receive it; one that
            nests a placeholder is kept as written.
        nests: Whether an argument nests a placeholder, whose value no
            reading as written can know.
    """

    name: str
    arguments: tuple[str, ...]
    nests: bool


def resolver_calls(text: str) -> Iterator[ResolverCall]:
    """Every resolver call of *text*, a call nested in another included, outer first.

    OmegaConf's own grammar reads *text*, so the surrounding literal text, an
    escaped ``\\${``, quotes and argument separators mean what they mean to
    the loader; nothing is resolved.
    """
    if INTERPOLATION not in text:
        return
    from omegaconf.grammar.gen.OmegaConfGrammarParser import OmegaConfGrammarParser as Grammar
    from omegaconf.grammar_parser import parse

    for node in _parse_nodes(parse(text, parser_rule="configValue")):
        if not isinstance(node, Grammar.InterpolationResolverContext):
            continue
        call: Any = node
        sequence = call.sequence()
        elements = () if sequence is None else tuple(sequence.element())
        yield ResolverCall(
            name=call.resolverName().getText(),
            arguments=tuple(_key_argument(element) for element in elements),
            nests=any(isinstance(n, Grammar.InterpolationContext) for n in _parse_nodes(sequence)),
        )


def referenced(text: str, names: Collection[str]) -> dict[str, list[str]]:
    """The first argument of every ``${name:...}`` of *text* whose *name* is one of *names*.

    Read as :func:`resolver_calls` reads *text*.

    Returns:
        The arguments by resolver name, as the resolver would receive them,
        in order of appearance; a name nothing references is absent.

    Raises:
        ConfigError: When a selected resolver's arguments nest another
            interpolation, whose value the caller cannot know as written.
    """
    found: dict[str, list[str]] = {}
    for call in resolver_calls(text):
        if call.name not in names:
            continue
        if call.nests:
            raise ConfigError(f"nests a placeholder in a {call.name} key")
        found.setdefault(call.name, []).append(call.arguments[0] if call.arguments else "")
    return found


def referenced_keys(text: str, at: tuple[str, ...]) -> Iterator[tuple[str, ...]]:
    """The path of every configuration key *text* copies its value from.

    ``${a.b}``, the relative ``${.b}`` and the resolvers that take a key, as
    ``${oc.select:a.b}``, are read. Nothing is resolved, so the part of a key
    that a nested placeholder names stays as written.

    Args:
        text: The string as written.
        at: The path of *text*, which a relative key starts from.

    Raises:
        ConfigError: When a placeholder names the section a key copies from,
            or the resolver of a call, which no reading as written can know.
    """
    if INTERPOLATION not in text:
        return
    from omegaconf.grammar.gen.OmegaConfGrammarParser import OmegaConfGrammarParser as Grammar
    from omegaconf.grammar_parser import parse

    for node in _parse_nodes(parse(text, parser_rule="configValue")):
        if isinstance(node, Grammar.InterpolationNodeContext):
            written: Any = node
            key = written.getText().removeprefix(INTERPOLATION).removesuffix("}").strip()
        elif isinstance(node, Grammar.InterpolationResolverContext):
            call: Any = node
            name = call.resolverName().getText()
            if INTERPOLATION in name:
                raise ConfigError(f"{'.'.join(at)} names its resolver with a placeholder: write it")
            if name not in _KEY_RESOLVERS or call.sequence() is None:
                continue
            key = _key_argument(call.sequence().element()[0])
        else:
            continue
        yield _absolute_path(key, at)


def _absolute_path(key: str, at: tuple[str, ...]) -> tuple[str, ...]:
    """The path *key* names, a relative key starting from *at*.

    Raises:
        ConfigError: When a placeholder names the section.
    """
    from omegaconf._utils import split_key

    parts = split_key(key)
    dots = next((index for index, part in enumerate(parts) if part), len(parts))
    path = (*at[:-dots], *parts[dots:]) if dots else tuple(parts)
    if path and INTERPOLATION in path[0]:
        raise ConfigError(
            f"{'.'.join(at)} names the section it copies with a placeholder: write it"
        )
    return path


def _key_argument(element: Any) -> str:
    """The key a resolver receives as *element*, as written when it nests a placeholder."""
    from omegaconf.grammar.gen.OmegaConfGrammarParser import OmegaConfGrammarParser as Grammar
    from omegaconf.grammar_visitor import GrammarVisitor

    if any(isinstance(node, Grammar.InterpolationContext) for node in _parse_nodes(element)):
        return str(element.getText()).strip("'\"")
    literal = GrammarVisitor(lambda _key, _memo: None, lambda **_kwargs: None, None)
    return str(literal.visitElement(element))


def _parse_nodes(tree: Any) -> Iterator[Any]:
    """*tree* and every node under it, parents first; nothing for ``None``."""
    if tree is None:
        return
    yield tree
    for index in range(tree.getChildCount()):
        yield from _parse_nodes(tree.getChild(index))


def config_strings(
    node: object, path: tuple[str, ...] = ()
) -> Iterator[tuple[tuple[str, ...], str]]:
    """Every string of a configuration *node* as written, with its path of keys and indexes."""
    if isinstance(node, str):
        yield path, node
    elif isinstance(node, dict):
        for key, value in node.items():
            yield from config_strings(value, (*path, str(key)))
    elif isinstance(node, list):
        for index, value in enumerate(node):
            yield from config_strings(value, (*path, str(index)))


__all__ = ["ResolverCall", "config_strings", "referenced", "referenced_keys", "resolver_calls"]
