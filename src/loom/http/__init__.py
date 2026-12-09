"""Framework-neutral HTTP pieces every inbound surface shares.

:mod:`loom.http.asgi` holds the request body limit, the trace id middleware,
the standard error reply and the header names. :mod:`loom.http.auth`
authenticates a request, :mod:`loom.http.errors` maps an error to its reply,
:mod:`loom.http.cors` configures CORS and :mod:`loom.http.event` names what
they log. Nothing in this package imports a web framework, so the REST and
agent surfaces can both depend on it. :mod:`loom.http.fastapi` mounts them
with FastAPI.
"""
