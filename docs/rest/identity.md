# Caller identity and authorization

Loom answers "who is running this?" with one type, {class}`~loom.core.identity.Identity`,
produced by whatever mechanism authenticated the request and consumed by everything
downstream. Business rules never see a token, a header or an ASGI scope, so swapping
JWT for mutual TLS changes the composition root and nothing else.

```{contents}
:local:
:depth: 2
```

---

## The identity

```python
from loom.core.identity import Identity, current_identity

identity = current_identity()

identity.is_authenticated  # False for the anonymous caller
identity.subject  # stable caller id, "" when anonymous
identity.has_role("role_admin")  # exact match, never a prefix
identity.attribute("email")  # verified string attribute, or None
identity.mechanism  # "jwt", "api-key", ... — audit only
```

Two accessors fail closed instead of returning `None`:

| Call | Anonymous caller | Authenticated caller missing the value |
|------|------------------|----------------------------------------|
| `require_subject()` | raises `Unauthenticated` (401) | — |
| `require_attribute("email")` | raises `Unauthenticated` (401) | raises `Forbidden` (403) |

The distinction is deliberate: a 401 tells the caller that credentials would help, a
403 tells them they would not.

A caller who is authenticated, but not strongly or recently enough, gets a step-up
challenge (RFC 9470). Raise `InsufficientAuthentication(message, max_age=..., acr_values=...)`
from `loom.core.errors`; it answers 401 with code `insufficient_authentication` and

```
WWW-Authenticate: Bearer error="insufficient_user_authentication",
  error_description="<message>", max_age="300", acr_values="urn:mfa"
```

`max_age` and `acr_values` appear only when given. In the description, each
character RFC 6750 §3 does not allow becomes a space and runs of spaces collapse;
an empty result falls back to "A different authentication level is required",
and the result is cut at 256 characters. A non-`str` message, or `acr_values`
given as one `str` or `bytes` or holding a non-`str` value, raises `ValueError`.

A refusal that knows its cause can say it. `Forbidden(message, reason=..., missing=...)`
answers the same 403 with two more keys, each only when given:

```json
{"detail": {"code": "forbidden", "message": "Granting this needs a recent MFA sign-in",
            "reason": "mfa_required", "missing": ["grants.manage"], "trace_id": "abc-123"}}
```

Both keys are public. Leave them out where the response must not become an oracle for
the policy, as role-guarded routes do.

```{warning}
`repr(identity)` prints attribute **names** but never their values — they are personal
data and must not reach a log through a stray f-string.
```

`current_identity()` never returns `None`: with no authenticated caller it yields
`ANONYMOUS`, so no consumer can mistake "unknown" for "authorized".

---

## Reading the caller from a use case

Declare it in the signature, like every other Loom binding:

```python
from loom.core.identity import Identity
from loom.core.use_case import Caller, UseCase


class SendReceiptUseCase(UseCase[Receipt, None]):
    def __init__(self, mailer: Mailer) -> None:
        self._mailer = mailer

    async def execute(self, receipt_id: int, caller: Identity = Caller()) -> None:
        await self._mailer.send(to=caller.require_attribute("email"), receipt=receipt_id)
```

`Caller()` is a declaration, not an ambient read. The transport hands the identity to
the executor for that one execution, so the same use case behaves identically behind
HTTP and behind a Celery worker, where no context variable would have survived.

```{important}
Binding is **fail-closed**. If a transport executes a use case declaring `Caller()`
without handing an identity over, the execution raises `Unauthenticated` naming the use
case and the parameter. To run without a caller, a transport must pass `ANONYMOUS`
explicitly — the framework never substitutes it.
```

### A policy that narrows a query by owner

The most common use of the caller is not a role check but a data boundary:

```python
from loom.core.stores.repository.query import FilterGroup, FilterOp, FilterSpec, QuerySpec


def owned_by(query: QuerySpec, subject: str) -> QuerySpec:
    """Restrict *query* to the rows the caller owns, whatever else it asked for."""
    owner = FilterSpec(field="owner_id", op=FilterOp.EQ, value=subject)
    existing = query.filters.filters if query.filters else ()
    return replace(query, filters=FilterGroup(filters=(*existing, owner)))


class ListMyOrdersUseCase(UseCase[Order, PageResult[Order]]):
    read_only = True

    async def execute(
        self,
        query: QuerySpec,
        caller: Identity = Caller(),
    ) -> PageResult[Order]:
        return await self.main_repo.find(owned_by(query, caller.require_subject()))
```

The caller controls filters, sorting and pagination; the policy is applied after them,
so a crafted query cannot widen the result set.

---

## Route-level roles

For coarse-grained access, declare the roles on the route instead of writing the check
in every use case:

```python
class ReportsInterface(RestInterface[Report]):
    prefix = "/reports"
    requires_roles = ("report_reader",)  # default for every route
    routes = (
        RestRoute(use_case=ListReportsUseCase, method="GET", path="/"),
        RestRoute(
            use_case=PurgeReportsUseCase,
            method="DELETE",
            path="/",
            requires_roles=("report_admin",),  # route wins over the interface
        ),
    )
```

- Holding **any** declared role is enough; the tuple is a set of alternatives.
- The check runs before the use case is constructed, so a denied caller never causes a
  repository or a session to be resolved.
- A caller without the role — or without an identity at all — gets a `403` with the
  standard error body. The message does not name the required roles: the response must
  not become an oracle for the route's policy.
- Declaring nothing leaves the route open, so this is opt-in and additive.

Use `requires_roles` for "who may reach this endpoint" and `Caller()` for "what this
caller may see". They compose: a route can require a role and the use case can still
narrow the data to the caller's own rows.

(rest-public-routes)=

## Public routes

A route that must be served without credentials declares it on the route; an
auto-CRUD interface names the operations it opens. FastAPI and Lambda HTTP serve it
the same way: the one authentication middleware both mount lets the request through
without authenticating it, and the use case runs as the anonymous caller.

```python
class ProductsInterface(RestInterface[Product]):
    prefix = "/products"
    auto = True
    include = ("create", "get", "list")
    public = ("list", "get")  # create still needs a token


class CatalogInterface(RestInterface[Product]):
    prefix = "/catalog"
    routes = (
        RestRoute(use_case=ListFeatured, method="GET", path="/featured", public=True),
    )
```

```yaml
app:
  rest:
    interfaces:
      products:
        prefix: /products
        auto: true
        model: shop.models:Product
        include: [create, get, list]
        public: [list, get]
```

- There is no interface-wide switch. Each public operation is named, so adding an
  operation to `include` later never publishes it by accident.
- A public route has no caller. Start-up refuses one that requires roles (on the
  route or its interface) or whose use case's `execute` declares `Caller()`, and a
  `public` entry naming an operation the interface does not generate, or set on an
  interface that generates no CRUD route.
- `Agent()`, `Mcp()` and `Input()` are accepted on a public route; the handle runs as
  the anonymous caller.
- Not detected at start-up: `Caller()` taken by a constructor (of the use case or of a
  dependency) and `current_identity()` read in a use case body. Both see no caller and
  fail closed at run time.

What a public route opens, and what it does not:

- **One method.** A public `GET /products/{id}` opens `GET` requests that template
  matches; `DELETE /products/{id}` still needs a token.
- **A token is ignored, not verified.** A request to a public route is never
  authenticated: an expired or forged token gets the same answer as no token, and the
  use case sees the anonymous caller.
- **Every other route keeps its lock.** Starlette serves the first route that matches a
  request, so a public template can let through a request that a private route declared
  earlier answers (`GET /products/{sku}` before the public `GET /products/{id}`). In an
  application that authenticates, that private route answers `401` to an anonymous
  caller instead of running. An application without authentication serves every route
  anonymously, as before.
- **Start-up refuses what it can see.** A private literal route a public template
  admits (`GET /products/export` beside the public `GET /products/{id}`), a second route
  answering a public literal path, a route without a path (a `Host`) while anything is
  served without credentials, and an identity-bound SQL endpoint a public route admits.
- **Routes added after `create_app` returns are not checked**, and adding a public path
  after start-up is refused.
- Do not list a loom route in `exclude_paths`: declare it `public`. An excluded path is
  opened for every method, and the route itself still refuses an anonymous caller.

---

## Configuring authentication

### The built-in JWT mechanism

```yaml
app:
  rest:
    auth:
      jwt:
        public_keys:
          "2026-08": {alg: EdDSA, pem: "${ssm:/myapp/jwt/2026-08}"}
        audience: loom-api
        issuer: https://idp.example.com
        roles_claim: loom_roles
```

Claims are projected onto the identity: `sub` becomes the subject, `roles_claim`
becomes the roles, and every other **string** claim becomes an attribute. Registered
claims (`iss`, `aud`, `exp`, `nbf`, `iat`, `jti`) describe the token rather than the
caller and never cross. A malformed roles claim — a number, an object, a list holding
anything but non-empty strings — grants **no** role at all rather than a filtered
subset.

See {doc}`sql` for the full JWT reference and the SQL endpoint startup gates.

### Hardening rules

The verifier is strict where a mistake cannot be told apart from an attack, and relaxed
only where developers need it:

| Rule | Where it applies | Why |
|---|---|---|
| `audience` declared (`loom.rest.E002`) | staging and production | without it a token minted for another service on the same identity provider is accepted |
| `issuer` declared (`loom.rest.E003`) | staging and production | without it a token from any issuer holding the key is accepted |
| `leeway_seconds` at most 300 | always | a larger leeway silently extends every token's lifetime |
| HS secret of at least the hash size (32, 48 or 64 bytes for HS256, HS384, HS512), one algorithm per secret | always, verifier and issuer | RFC 7518 §3.2 and RFC 8725 §3.1; the check is on length, not strength, so generate the secret randomly, and a hex or base64 secret needs twice or a third more characters for the same strength |
| RSA key of at least 2048 bits, signing and published keys | always, verifier and issuer | RFC 7518 §3.3 |
| A blank (whitespace-only) secret is refused | always, verifier and issuer | A.8.24 |
| A key in a common encoding (PEM, OpenSSH, base64 or base64url DER, JWK) is never an HS secret | always, verifier and issuer | algorithm confusion: whoever holds the public half could sign |
| Each public key verifies only its own `alg` | `public_keys` entries written as `{alg, pem}` | RFC 8725 §3.1; the token cannot pick the algorithm |
| A public key is a PEM or OpenSSH public key of the type and curve its algorithm needs | always, at startup | a mismatch would refuse every token; an unparsed key skipped the RSA size check |
| The resolved audience and issuer are checked against the environment the app is composed for | staging and production, at startup | the static check sees only the written value |
| `accepted_types` | opt-in | an RFC 9068 provider marks access tokens `at+jwt`; declaring it stops an ID token being used as an access token |

The two deployment checks follow `LOOM_ENV`: they do not run in `development` or `test`,
and an unset `LOOM_ENV` counts as production. Silencing one is explicit
(`checks.silenced: [loom.rest.E002]`) and logged. The same rule is applied again at
startup to the resolved values, so a placeholder that resolves to nothing is refused
too. Pair `accepted_types: [at+jwt]` with `JwtIssuerConfig(typ="at+jwt")` when
loom issues the tokens itself.

Remote JWKS with key rotation is not in the built-in verifier yet: it is network I/O
with state and an SSRF surface. Plug a custom `Authenticator` for that meanwhile.

For tests, `loom.testing.jwt_test_auth()` makes a compliant secret and returns the
matching config and a token minter.

### Where a key comes from

The configurator resolves the key; these settings only judge it. Any placeholder works:
`${file:...}` reads a local file or a cloud object (`s3://`, `gs://`, `abfss://`, the
same paths `load_config` reads), and `${secrets:...}` or `${ssm:...}` read AWS. A secret
lands in a `Secret`, which no repr, log or dump shows. The raw configuration tree still
holds the resolved text before it is typed, so never dump it whole (for example with
`OmegaConf.to_yaml(cfg, resolve=True)`): dump typed sections with `dump_config`.

```yaml
app:
  rest:
    auth:
      jwt:
        secret: ${file:/run/secrets/jwt}          # HS*: one algorithm
        algorithms: [HS256]
```

```yaml
      jwt:
        public_keys:                               # RS*, PS*, ES*, EdDSA
          rsa-2025: {alg: RS256, pem: "${ssm:/myapp/jwt/rsa-2025}"}
          ec-2026:  {alg: ES256, pem: "${file:s3://keys/jwt/ec-2026.pem}"}
```

Each `{alg, pem}` entry verifies only its own algorithm, so `algorithms` is not written
and a rotation can change the key type under a new `kid`. The released forms still
load: `secret_path` (a local path or, as `${file:...}` reads, a cloud URI), and `public_keys` entries as PEM text with a shared `algorithms`
list, where each key keeps only the algorithms of its own type (an RSA key never takes
`EdDSA`). One configuration uses one form or the other, never both. Keys are
read once at startup, so rotating one takes a restart.

### The issuer signing key

`signing_key` is the key itself, as a `Secret`: a PEM private key for RS*, PS*, ES* and
EdDSA, a secret of at least the hash size for HS*. Bound from configuration, a
placeholder resolves it; built in code, wrap it. In code the algorithm is a
`JwtAlgorithm` member (`from loom.http.auth.keys import JwtAlgorithm`); configuration
writes its value, such as `EdDSA`:

```python
config = JwtIssuerConfig(
    signing_key=Secret(Path("/run/secrets/jwt.pem").read_text()),
    algorithm=JwtAlgorithm.EDDSA,
    audience="my-api",
    issuer="my-gateway",
    roles_claim="loom_sql_roles",
    kid="2026-08",
)
```

A plain string is refused, so the key cannot reach a dump. A shared HS secret means
every service that verifies can also mint, and choosing an HS `algorithm` for the
issuer is the whole opt-in: there is no separate acknowledgement flag. Prefer an
asymmetric key whenever more than one service verifies.

### Deriving the verifier from the signing key

The service that both issues and verifies should not configure the public key by hand:
two values that must match are two values that can disagree, and a stale public key
does not fail loudly. Derive it instead:

```python
issuer = JwtIssuerConfig(
    signing_key=Secret(signing_pem),
    algorithm=JwtAlgorithm.EDDSA,
    kid="2026-09",
    audience="orders-api",
    issuer="https://auth.example.com",
    roles_claim="roles",
    typ="at+jwt",
)
auth = JwtAuthConfig.for_issuer(
    issuer, previous_keys={"2026-08": JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=previous_public_pem)}
)
```

Everything that must match is read from the issuer settings, so the verifier cannot
drift from them: the key, algorithm, audience, issuer, roles claim and `typ`. Only
what belongs to the verifier is passed apart: `previous_keys`, the clock-skew
`leeway_seconds` and `exclude_paths`. `previous_keys` keeps the earlier `kid`
published for one rotation window; it is public material, so unlike the signing key
it is safe to carry as a value, and each one names its own algorithm. A symmetric
issuer shares its secret instead.

### A mechanism of your own

Implement {class}`~loom.http.auth.abc.Authenticator` and hand it to `create_app`:

```python
from loom.core.identity import Identity
from loom.http.auth.abc import Authenticator, RequestCredentials


class ApiKeyAuthenticator:
    name = "api-key"
    provides_roles = True

    def __init__(self, keys: KeyStore) -> None:
        self._keys = keys

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        key = credentials.header("x-api-key")
        owner = await self._keys.owner_of(key) if key else None
        if owner is None:
            return None  # a refusal, with no reason attached
        return Identity(
            subject=owner.id,
            roles=owner.roles,
            attributes={"email": owner.email},
            mechanism=self.name,
        )


# config/app.yaml declares it: app.rest.auth.custom: true
app = create_app("config/app.yaml", authenticator=ApiKeyAuthenticator(store))
```

The configuration names the mechanism: `app.rest.auth.custom: true` says an
authenticator is passed in code, so `loom check --deploy` sees authentication
the way `create_app` builds it. `create_app` refuses an `authenticator`
without `custom: true`, `custom: true` without an `authenticator`, and
`custom: true` beside `app.rest.auth.jwt`.

- `RequestCredentials` exposes headers (case-insensitive), path and peer address —
  and deliberately not the body, which would have to be buffered before deciding
  whether the caller exists at all.
- Returning `None` is a refusal. It carries no reason on purpose: the `401` must not
  say which part of the credentials failed.
- Raising {class}`~loom.http.auth.errors.AuthenticationUnavailable` means the credentials
  cannot be checked right now — the identity provider's key set, the key store or a
  revocation list is unreachable. The request answers `503` with
  `code: service_unavailable`, a fixed message and the `trace_id`, and no
  `WWW-Authenticate` challenge, so clients keep credentials that are still valid. The
  exception's message and its chained cause go to the server log at `WARNING`, never
  to the caller. Raised outside an authenticator — from a use case, for instance —
  {class}`~loom.http.errors.HttpErrorMapper` answers `503` with a fixed message and
  logs the exception's, like any `5xx` `CodedError`. Any other exception from an authenticator keeps
  answering `500`.

  ```python
  try:
      owner = await self._keys.owner_of(key)
  except KeyStoreError as exc:
      raise AuthenticationUnavailable("key store unreachable") from exc
  ```
- `provides_roles` is read by startup gates — a role-based SQL endpoint refuses to
  mount behind a mechanism that issues no role.
- The authenticator argument is mutually exclusive with `app.rest.auth.jwt`: two
  mechanisms would mean two sources of truth for the caller.

Everything else — `requires_roles`, `Caller()`, SQL role resolution — works unchanged,
because none of it knows what a token is.

### Paths served without authentication

`exclude_paths` is for paths loom does not declare as routes, such as a hand-added
endpoint or a mounted sub-application; a loom route is opened with
{ref}`public <rest-public-routes>`. Left unset, `exclude_paths` follows the paths the application
actually publishes —
`docs_url`, `redoc_url`, `openapi_url`, the metrics endpoint when enabled and
`/health` — instead of a hardcoded list that goes stale the moment an operator moves
Swagger. An explicit list replaces that detection entirely, so it must name `/health`
itself for the readiness probe to stay anonymous.

```{warning}
Exclusions are matched by the **router**, not by string comparison. A route declared
as `/{tenant}` answers `/openapi.json` too, so excluding the schema would serve a
business route with no credentials at all. `create_app` walks the registered routes at
startup and refuses to boot when an exclusion is captured that way. An excluded path
declared by more than one route (another method, a mount) aborts startup as well,
because the exclusion would open every one of them.
```

An authenticated application that still publishes its OpenAPI document anonymously
gets a startup warning: the schema lists every route, parameter and field. Set
`app.rest.openapi_url: null` (with `docs_url` and `redoc_url`) in production.

---

## Request limits and CORS

```yaml
app:
  rest:
    max_body_bytes: 1048576
    cors:
      allow_origins: ["https://app.example.com"]
      allow_credentials: true
      allow_methods: [GET, POST]
```

`max_body_bytes` is 1 MiB, applied to every route.

- **Body size.** Neither uvicorn nor Starlette caps a request body, so a chunked upload
  with no end takes the worker down. The cap is enforced by a middleware — it covers
  routes the application mounted by hand too — and endpoints with a stricter budget,
  such as the SQL one, apply theirs on top.
- **Pagination.** Both adapters clamp the requested limit, or the default of 50
  when `?limit=` is omitted, to `app.rest.defaults.max_limit` (1000 by default).
  FastAPI advertises the same maximum and effective default in OpenAPI.
  Nonpositive `limit` or `page` values return `400`. A route that resolves to
  `cursor` needs a codec configured under `stores.settings.cursors` before the
  application can start. Explicit `pagination_mode: offset` on a route takes
  precedence over an inherited cursor mode.
- **CORS** is only mounted when the section exists. `allow_origins: ["*"]` together
  with `allow_credentials: true` fails at config parse: Starlette does not reject that
  pair, it starts reflecting the caller's `Origin` and allowing credentials, which
  turns the wildcard into "any site, with cookies". Preflight `OPTIONS` requests are
  answered before authentication — they carry no credentials by definition — while the
  request that follows is authenticated normally.
- **Trace ids** supplied by the caller are accepted only when they match
  `[A-Za-z0-9._-]{1,128}`; anything else is replaced by a generated one, because the
  value is echoed back and reaches every log line.

Fields of your own — an audit `request_id`, a tenant — join every log record the same
way through `loom.core.logger.log_context`, whoever emits it (see the
[logging guide](../guides/logging.md)).
The values belong to the current task, so concurrent requests never see each other's,
and each key regains its previous value when the block exits, even by exception:

```python
import logging

from loom.core.logger import log_context

logger = logging.getLogger(__name__)

with log_context(request_id=audit_request_id):
    logger.info("audit.recorded")  # carries request_id
```

---

## Identity in jobs

A context variable does not cross a broker, so the identity travels inside the job
envelope:

```python
class ExportUseCase(UseCase[Export, None]):
    async def execute(self, jobs: JobService = ..., caller: Identity = Caller()) -> None:
        jobs.dispatch_after_commit(BuildExportJob, payload={"format": "csv"})
```

`dispatch_after_commit` captures the caller at registration time, the worker republishes it for the
whole task and hands it to the executor, and a job dispatching another job propagates
the same caller onward.

An envelope minted before this contract carries no identity: the job runs without a
caller, and a job declaring `Caller()` fails closed with a message naming what is
missing — rather than running as an unknown caller.

---

## Testing

```python
from loom.core.identity import ANONYMOUS, Identity
from loom.testing.runner import UseCaseTest

caller = Identity(subject="user-1", roles=("report_reader",), mechanism="test")

result = await UseCaseTest(ListMyOrdersUseCase(repo)).with_caller(caller).run()

# Pin the unauthenticated path explicitly:
with pytest.raises(Unauthenticated):
    await UseCaseTest(ListMyOrdersUseCase(repo)).with_caller(ANONYMOUS).run()
```

`GoldenHarness.run(..., identity=...)` takes the same argument. Omitting it on a use
case that declares `Caller()` raises `Unauthenticated`: an authorization test that
forgot to state whose request it is would otherwise be vacuous.

---

## Migrating from `jwt_claims`

`scope["state"]["jwt_claims"]` has been removed. It was a second, transport-shaped
source of truth for a security decision, sitting next to the identity context — and two
sources of truth for who the caller is were the defect this design closes.

| Before | Now |
|--------|-----|
| `request.scope["state"]["jwt_claims"]["sub"]` | `current_identity().subject` |
| `jwt_claims["email"]` | `current_identity().attribute("email")` |
| `jwt_claims.get("loom_roles", [])` | `current_identity().roles` |
| reading claims inside `execute()` | declaring `caller: Identity = Caller()` |

Other renames in the same change:

- `auth: jwt` → `auth: identity`; `jwt` is no longer accepted.
- The `401` error code is now `unauthenticated`, matching
  `ErrorCode`, and the response carries a
  `WWW-Authenticate: Bearer` challenge.
