# Installer recipe

A port, its HTTP adapter, the settings it reads and the installer that binds it and
closes its client. Copy it, change the names, and replace `tests.docs.examples` with
your own package. loom's tests run this code.

**Needs** `httpx`, and `pytest` with `pytest-asyncio`. The configuration below also
needs the `aws` extra, which reads the secret, and `loom check` the `cli` extra.

**The port, the adapter and the installer**, for instance `app/mailing.py`:

```{literalinclude} ../../tests/docs/examples/mailing.py
:language: python
```

**The configuration**, in `config/base.yaml`. loom finds the installer by scanning
`app.packages`, which it imports from `app.code_path`; `app` needs an `__init__.py`,
even an empty one:

```yaml
app:
  name: shop
  code_path: ..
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

- `code_path` is the directory that holds the package, relative to that of the first
  configuration file, and `src` by default. From `config/base.yaml` it is `..` for `app/`
  at the root of the project and `../src` for `src/app/`. When it points elsewhere, the
  error ends in `No module named 'app'`.
- One installer per area or configuration section, never one per class. Use cases and
  jobs need none.
- A secret goes in a `Secret[...]` field; loom refuses it in a `str`.
- A setting that is missing or has the wrong type stops the application at start-up.
  `loom check --deploy` reports it before, except the type of a `${...}` value, which
  is known only at start-up.
- What must be closed is declared in `resources`. The installer keeps what it opened and
  closes that, never what the container resolves, which a test may have replaced.
- `install` runs before every binding exists. Resolve what other installers bind in a
  factory, `container.register(Key, factory, scope=Scope.APPLICATION)`.

**To go further**: readiness and the opening order
([resources](../getting-started/composition.md#resources-your-application-owns)),
where a secret is kept ([secrets](../rest/secrets.md)) and what the container builds by
itself ([autowiring](../guides/ports-and-adapters.md#autowiring-and-start-up-refusals)).
