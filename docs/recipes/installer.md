# Installer recipe

A port, its HTTP adapter, the settings it reads and the installer that binds it and
closes its client. Copy it, change the names, and replace `tests.docs.examples` with
your own package. loom's tests run this code.

**Needs** `httpx`, and `pytest` with `pytest-asyncio`.

**The port, the adapter and the installer**, for instance `app/mailing.py`:

```{literalinclude} ../../tests/docs/examples/mailing.py
:language: python
```

**The configuration**. List the module's package in `app.packages`, so loom finds the
installer:

```yaml
app:
  packages: [app]

secrets:
  mailer_token: {ssm: /shop/production/mailer-token}

mailer:
  url: https://mail.example.com
  token: ${secrets:mailer_token}
```

**The test**, for instance `tests/test_mailing.py`:

```{literalinclude} ../../tests/docs/examples/test_mailing.py
:language: python
```

To test what uses the port, bind a double with an installer of the test: the
[job recipe](job.md#job-recipe) does it.

Project setup, once per project: the `pyproject.toml` and `tests/conftest.py` of the
[use case recipe](use-case.md#use-case-recipe).

**What usually goes wrong**

- One installer per area or configuration section, never one per class. Use cases and
  jobs need none.
- A secret goes in a `Secret[...]` field; loom refuses it in a `str`.
- A setting that is missing or has the wrong type stops the application at start-up,
  and `loom check --deploy` reports it before.
- What must be closed is declared in `resources`. loom closes it even when another
  resource fails to.
- `install` runs before every binding exists. Resolve what other installers bind in a
  factory, `container.register(Key, factory, scope=Scope.APPLICATION)`.

**To go further**: readiness and the opening order
([resources](../getting-started/composition.md#resources-your-application-owns)),
where a secret is kept ([secrets](../rest/secrets.md)) and what the container builds by
itself ([autowiring](../guides/ports-and-adapters.md#autowiring-and-start-up-refusals)).
