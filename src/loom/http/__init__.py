"""Framework-neutral HTTP pieces every inbound surface shares.

:mod:`loom.http.asgi` holds the request body limit, its ASGI middleware and
the standard error reply. Nothing in this package imports a web framework, so
the REST and agent surfaces can both depend on it.
"""
