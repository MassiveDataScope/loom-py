# Job recipe

A job that reads a message, calls a port and sends the next job, and the test that
runs both. Copy it, change the names, and replace `tests.docs.examples` with your
own package. loom's tests run this code.

**Needs** the `sqlalchemy` and `testing` extras, `aiosqlite`, and `pytest` with
`pytest-asyncio`.

**The jobs**, for instance `app/receipts.py`. `Mailer` and what binds it are in the
[installer recipe](installer.md#installer-recipe):

```{literalinclude} ../../tests/docs/examples/receipts.py
:language: python
```

**The test**, for instance `tests/test_receipts.py`:

```{literalinclude} ../../tests/docs/examples/test_receipts.py
:language: python
```

Project setup, once per project: the `pyproject.toml` and `tests/conftest.py` of the
[use case recipe](use-case.md#use-case-recipe), and the `app` section, with its
`code_path`, of the [installer recipe](installer.md#installer-recipe).

**What usually goes wrong**

- A queue may deliver a message twice, even at the same time, and a job that is retried
  runs again from the start. Make each effect repeatable: a key the provider
  recognises, a write that ignores the row that exists.
- `dispatch_after_commit` sends the next job only if this one succeeds.
  `dispatch_now` sends it at once, even if this one fails later.
- The queue is `__input_queue__`; `__queue__` is refused. `__output_queues__` sends
  nothing: it tells the deployment which queues the job may write to.
- The attempt limit is configuration, never code: `jobs.<Job>.retry.max_attempts`,
  or the queue's own limit when it has a dead-letter queue.
- In a test, `jobs.run` executes one job and raises what it raises; the error of a
  dispatched job is handled by its retry policy, so the test does not see it.
- A job needs no installer: the container builds it from its constructor.

**To go further**: send a job from a use case
([dispatch a job](../rest/celery.md#dispatch-a-job)), choose what carries it, Celery
or SQS ([transports](../rest/celery.md#pick-the-job-transport)), retries and
postponement ([retry policy](../rest/celery.md#retry-policy)) and countdowns in a test
([inline jobs](../rest/testing.md#inline-jobs)).
