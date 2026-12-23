# Use case recipe

A command, a stored model, two derived fields, two rules and the unit test. Copy
it, change the names, and replace `tests.docs.examples` with your own package.
loom's tests run this code.

**Needs** the `testing` extra, and `pytest` with `pytest-asyncio`.

**The use case**, for instance `app/bookings.py`:

```{literalinclude} ../../tests/docs/examples/bookings.py
:language: python
```

**The test**, for instance `tests/test_bookings.py`:

```{literalinclude} ../../tests/docs/examples/test_bookings.py
:language: python
```

Project setup, once per project. In `pyproject.toml`:

```toml
[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["."]
asyncio_mode = "auto"
```

In `tests/conftest.py`:

```{literalinclude} ../../tests/docs/examples/conftest.py
:language: python
```

**What usually goes wrong**

- The request and the response use camelCase names, `guestName`. A payload may
  also send `guest_name`; a violation names the field as Python does.
- `Rule.check` takes a function that returns the error, a text or a
  `RuleViolationError`, or `None`.
  `Rule.forbid` takes one that returns `True` when the command is refused.
- Every failing rule arrives in one `RuleViolationsError`; read its `violations`,
  each with `field` and `message`. Over HTTP it is a 422.
- Import what the annotations of `execute` name at module level, not under
  `TYPE_CHECKING`: loom reads them when it runs.

**To go further**: load or check an entity first
([input markers](../rest/use-case-dsl.md#input-markers)), partial updates
([commands](../rest/use-case-dsl.md#commands)) and routes
([REST quickstart](../getting-started/rest.md)).
