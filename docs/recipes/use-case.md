# Use case recipe

Create an entity, with two derived fields and two rules, and change one that exists,
with their unit tests. Copy it, change the names, and replace `tests.docs.examples` with your own package.
loom's tests run this code.

**Needs** the `testing` extra, and `pytest` with `pytest-asyncio`.

**The use cases**, for instance `app/bookings.py`:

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

The configuration that finds the package, its `app` section with `code_path`, is in the
[installer recipe](installer.md#installer-recipe).

**What usually goes wrong**

- `LoadById` reads the repository of the model, not `main_repo`. A test registers both,
  `with_main_repo(bookings).with_deps(Booking, bookings)`, even when they are the same.
- `LoadById` raises `NotFound` before the rules and `execute` run: over HTTP, a 404. A
  change the stored state does not allow raises `Conflict`, a 409.
- The request and the response use camelCase names, `guestName`. A payload may
  also send `guest_name`; a violation names the field as Python does.
- `Rule.check` takes a function that returns the error, a text or a
  `RuleViolationError`, or `None`.
  `Rule.forbid` takes one that returns `True` when the command is refused.
- Every failing rule arrives in one `RuleViolationsError`; read its `violations`,
  each with `field` and `message`. Over HTTP it is a 422.
- Import what the annotations of `execute` name at module level, not under
  `TYPE_CHECKING`: loom reads them when it runs.

**To go further**: load by another field or check that an entity exists
([input markers](../rest/use-case-dsl.md#input-markers)), partial updates
([commands](../rest/use-case-dsl.md#commands)) and routes
([REST quickstart](../getting-started/rest.md)).
