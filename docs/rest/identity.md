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
from loom.core.identity import Identity, IdentityContext

identity = IdentityContext.current().effective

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

With no authenticated caller, `IdentityContext.current().effective` yields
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

## Public routes

A route that must be served without credentials declares it on the route; an
auto-CRUD interface names the operations it opens:

```python
class ProductsInterface(RestInterface[Product]):
    prefix = "/products"
    auto = True
    include = ("create", "get", "list")
    public = ("list", "get")  # create still needs a token


class CatalogInterface(RestInterface[Product]):
    prefix = "/catalog"
    routes = (RestRoute(use_case=ListFeatured, method="GET", path="/featured", public=True),)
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
- A constructor (of the use case or a dependency) that declares `Caller()` fails
  closed at run time. Reading `IdentityContext.current().effective` in the
  use case body returns `ANONYMOUS`. Use a protected route and declare
  [`Caller()` on `execute()`](#reading-the-caller-from-a-use-case) to require an
  authenticated caller. For an explicit check on an ambient identity, call
  `IdentityContext.current().effective.require_subject()`, which raises
  `Unauthenticated` for `ANONYMOUS`.

A public route never asks the authentication mechanism: a token sent to it is
ignored, the use case runs as the anonymous caller, and the route keeps answering
while the mechanism cannot reach its keys.

---

## Configuring authentication

### The built-in JWT mechanism

```yaml
app:
  rest:
    auth:
      jwt:
        public_keys:
          "2026-08": {alg: EdDSA, pem: "${secrets:jwt_2026_08}"}
        audience: loom-api
        issuer: https://idp.example.com
        roles_claim: loom_roles
```

Claims are projected onto the identity: `subject_claim` (`sub` by default) becomes the
subject, `roles_claim` becomes the roles, and every other **string** claim becomes an attribute. Registered
claims (`iss`, `aud`, `exp`, `nbf`, `iat`, `jti`) describe the token rather than the
caller and never cross. A malformed roles claim — a number, an object, a list holding
anything but non-empty strings — grants **no** role at all rather than a filtered
subset.

A token without the subject claim is refused. Name another claim when `sub` is the identity
provider's own id and the token also carries yours; `sub` then neither stands in for it nor
becomes an attribute.

See {doc}`sql` for the full JWT reference and the SQL endpoint startup gates.

### With the keys an identity provider publishes

`jwks_url` verifies tokens signed by an OIDC provider such as Cognito, Auth0 or Keycloak
with the public keys it publishes, so no key is copied into the configuration and a
rotation needs no deployment:

```yaml
app:
  rest:
    auth:
      jwt:
        jwks_url: https://idp.example.com/.well-known/jwks.json
        algorithms: [RS256]
        issuer: https://idp.example.com
        audience: shop-api
        required_claims: {token_use: access}
        subject_claim: person_id
        roles_claim: role
```

- The keys are read on the first token, not at startup, and again every 5 minutes. A token
  that names an unknown `kid` also triggers a read, at most one every 10 seconds, so
  invented key ids cannot flood the provider. A key withdrawn by the provider may verify
  for those 5 minutes.
- While the provider cannot be reached, the keys in memory keep verifying for up to an
  hour. After that, or when a token names a key they do not hold, the answer is `503`, not
  `401`: the token may be valid. Each failed read logs `loom.http.key_set_unreadable`.
- Each key verifies only the algorithm it is published for, and only if `algorithms` lists
  it. When no published key fits, every token answers `401` and
  `loom.http.key_set_unusable` is logged.
- `audience` is compared with the token's `aud`. Cognito's access tokens carry no `aud` by
  default. Either its pre token generation trigger (event `V2_0` or later) adds one, which
  must be the app client id, or the login asks for one with `resource`, the URL of the API.
- The URL must be `https` and is always the configured one; a token cannot name another.
  Redirects are not followed.
- The process needs network access to that URL. A Lambda behind an API Gateway authorizer
  does not: use `api_gateway`.

`required_claims` lists claims the token must carry with exactly that text. **Set it, or
`accepted_types`, whenever the provider also issues ID tokens.** Cognito publishes the keys
of its ID and access tokens at the same URL and tells the tokens apart with `token_use`;
without the rule, the ID token opens the API too. It is available in `jwt` with any key
source and in `api_gateway`.

### With Amazon Cognito

`provider: cognito` settles what every Cognito pool has in common, so only your own values
are left to write:

```yaml
app:
  rest:
    auth:
      jwt:
        provider: cognito
        issuer: https://cognito-idp.eu-west-1.amazonaws.com/eu-west-1_shop
        client: shop-web
        roles_claim: role
```

- The keys are read from the pool, with the algorithm it signs with. `jwks_url`,
  `algorithms` and any other key are refused beside it.
- Only an access token of `client` is accepted: `client_id` has to match and `token_use` has
  to be `access`. An ID token answers `401`.
- `audience` is not needed, because Cognito leaves `aud` out of its access tokens by
  default. When it is set, `aud` is compared too.

`api_gateway` takes the same `provider` and `client`. Any other provider is configured as
in the sections above.

### Behind an API Gateway JWT authorizer

A Lambda service can leave the signature to the JWT authorizer of its API Gateway HTTP
API, and then needs no key and no network access to the identity provider:

```yaml
app:
  rest:
    auth:
      api_gateway:
        issuer: https://idp.example.com
        audience: shop-api
        subject_claim: person_id
        roles_claim: role
```

The mechanism reads the claims the authorizer verified, which arrive in the event
(`requestContext.authorizer.jwt.claims`, payload format 2.0), and projects them as `jwt`
does. It never reads the `Authorization` header.

- A private route whose event carries no verified claims answers 401. Attach the
  authorizer to every route the application does not declare `public`.
- `issuer` and `audience` are required and compared again with `iss` and `aud`. The `aud`
  claim holds that one value. API Gateway also accepts a token with `client_id` and no
  `aud`, as Cognito's access tokens are by default: configure those with `provider: cognito`
  and `client` instead of `audience`.
- The authorizer lets an ID token of the same client through. `provider: cognito` refuses
  it; with another provider use `required_claims`, or require a scope of your own on every
  private route.
- API Gateway passes every claim as text. A list of roles arrives as the single text
  `[a b]`, which matches no role: put one role in `roles_claim`, as a plain string. Numbers
  and booleans become attributes too, so compare with `"true"` instead of testing truth.
- Whoever may invoke the function directly can write any claims in the event. Grant
  `lambda:InvokeFunction` to that API only.
- Only Lambda serves it. `FastAPIRuntime` refuses to start with it.

On a developer's machine, `local.yaml` replaces the mechanism and the rest of the
application does not change. With the real login, set `api_gateway: null` and the `jwt`
section [with the provider's `jwks_url`](#with-the-keys-an-identity-provider-publishes).
Without it, use a local secret:

```yaml
secrets:
  local_jwt: {file: .secrets/local-jwt}
app:
  rest:
    auth:
      api_gateway: null
      jwt:
        secret: ${secrets:local_jwt}
        algorithms: [HS256]
        audience: local
        issuer: local
        subject_claim: person_id
        roles_claim: role
```

### Hardening rules

The verifier is strict where a mistake cannot be told apart from an attack, and relaxed
only where developers need it:

| Rule | Where it applies | Why |
|---|---|---|
| `audience`, or `client` with a `provider`, declared (`loom.rest.E002`) | deployed environments | without it a token minted for another service on the same identity provider is accepted |
| `issuer` declared (`loom.rest.E003`) | deployed environments | without it a token from any issuer holding the key is accepted |
| One mechanism selected per `auth` section (`loom.rest.E004`) | deployed environments; the configuration decode refuses it always | two of `jwt`, `api_gateway` and `custom: true` leave unclear which mechanism verifies callers |
| `leeway_seconds` at most 300 | always | a larger leeway silently extends every token's lifetime |
| HS secret of at least the hash size (32, 48 or 64 bytes for HS256, HS384, HS512), one algorithm per secret | always, verifier and issuer | RFC 7518 §3.2 and RFC 8725 §3.1; the check is on length, not strength, so generate the secret randomly, and a hex or base64 secret needs twice or a third more characters for the same strength |
| RSA key of at least 2048 bits, signing and published keys | always, verifier and issuer | RFC 7518 §3.3 |
| A blank (whitespace-only) secret is refused | always, verifier and issuer | A.8.24 |
| A key in a common encoding (PEM, OpenSSH, base64 or base64url DER, JWK) is never an HS secret | always, verifier and issuer | algorithm confusion: whoever holds the public half could sign |
| Each public key verifies only its own `alg` | `public_keys` entries written as `{alg, pem}` | RFC 8725 §3.1; the token cannot pick the algorithm |
| A public key is a PEM or OpenSSH public key of the type and curve its algorithm needs | always, at startup | a mismatch would refuse every token; an unparsed key skipped the RSA size check |
| The resolved audience and issuer are checked against the environment the app is composed for | deployed environments, at startup | the static check sees only the written value |
| `accepted_types` | opt-in | an RFC 9068 provider marks access tokens `at+jwt`; declaring it stops an ID token being used as an access token |
| `required_claims` | opt-in | the same protection for a provider that marks its access tokens with a claim, such as Cognito's `token_use` |
| `jwks_url` is `https` and never taken from a token | always | whoever answers that URL decides which tokens are valid |

The deployment checks follow `LOOM_ENV`: they do not run in `local` or `test`,
and an unset `LOOM_ENV` counts as production. Silencing one is explicit
(`checks.silenced: [loom.rest.E002]`) and logged. The same rule is applied again at
startup to the resolved values, so a placeholder that resolves to nothing is refused
too. Pair `accepted_types: [at+jwt]` with `JwtIssuerConfig(typ="at+jwt")` when
loom issues the tokens itself.

For tests, `loom.testing.jwt_test_auth()` makes a compliant secret and returns the
matching config and a token minter.

### Where a key comes from

The configurator resolves the key; these settings only judge it. `${secrets:<name>}`
reads a secret declared under `secrets` (see [Secrets by service](secrets.md)): an SSM
parameter, a Secrets Manager secret, or a `file`, a local file or a cloud object
(`s3://`, `gs://`, `abfss://`, the same paths `ConfigContext.from_yaml` reads). A secret
lands in a `Secret`, which no repr, log or dump shows. The raw configuration tree still
holds the resolved text before it is typed, so never dump it whole (for example with
`OmegaConf.to_yaml(cfg, resolve=True)`): dump typed sections with `dump_config`.

```yaml
secrets:
  jwt_secret: {file: /run/secrets/jwt}
  jwt_ec_2026: {file: "s3://keys/jwt/ec-2026.pem"}

app:
  rest:
    auth:
      jwt:
        secret: ${secrets:jwt_secret}             # HS*: one algorithm
        algorithms: [HS256]
```

Use [detect-secrets](https://github.com/Yelp/detect-secrets) as a pre-commit
hook to catch literal keys in YAML. `loom check` checks the configuration's
shape. Startup verifies that the key resolves.

```yaml
# .pre-commit-config.yaml
repos:
  - repo: https://github.com/Yelp/detect-secrets
    rev: v1.5.0
    hooks:
      - id: detect-secrets
        args: ["--baseline", ".secrets.baseline"]
```

Run `detect-secrets scan > .secrets.baseline` once, then review and commit the
baseline. Placeholders such as `secret: ${oc.env:JWT_SECRET}` pass the scan.
[Gitleaks](https://github.com/gitleaks/gitleaks) is an alternative that can
also scan Git history. Both scanners miss a key written as a placeholder's
fallback, so leave the fallback out of secret placeholders.

```yaml
      jwt:
        public_keys:                               # RS*, PS*, ES*, EdDSA
          rsa-2025: {alg: RS256, pem: "${secrets:jwt_rsa_2025}"}
          ec-2026:  {alg: ES256, pem: "${secrets:jwt_ec_2026}"}
```

Each `{alg, pem}` entry verifies only its own algorithm, so `algorithms` is not written
and a rotation can change the key type under a new `kid`. The released form still
loads: `public_keys` entries as PEM text with a shared `algorithms`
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
    issuer,
    previous_keys={
        "2026-08": JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=Secret(previous_public_pem))
    },
)
```

Everything that must match is read from the issuer settings, so the verifier cannot
drift from them: the key, algorithm, audience, issuer, roles claim and `typ`. Only
what belongs to the verifier is passed apart: `previous_keys` and the clock-skew
`leeway_seconds`. `previous_keys` keeps the earlier `kid`
published for one rotation window; it is public material, so unlike the signing key
it is safe to carry as a value, and each one names its own algorithm. A symmetric
issuer shares its secret instead.

### A mechanism of your own

Implement {class}`~loom.http.auth.abc.Authenticator` and bind it in an installer
in a package listed in `app.packages`. This example gives one service account a
shared API key and checks the configured credential before serving.

```python
from contextlib import nullcontext
from hmac import compare_digest

import httpx

from loom.core.di.container import LoomContainer
from loom.core.di.installer import ConfiguredInstaller
from loom.core.identity import Identity
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.core.resources import Resource
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.errors import InvalidCredentials


class ApiKeySettings(LoomFrozenStruct):
    api_key: Secret[str]
    verification_url: str

    def __post_init__(self) -> None:
        if len(self.api_key.reveal()) < 32:
            raise ValueError("The configured API key must be at least 32 characters.")


class ApiKeyAuthenticator:
    name = "api-key"
    provides_roles = False
    www_authenticate = 'ApiKey header="X-API-Key"'

    def __init__(self, settings: ApiKeySettings) -> None:
        self._settings = settings

    async def verify_credential(self) -> None:
        async with httpx.AsyncClient(timeout=5) as client:
            response = await client.get(
                self._settings.verification_url,
                headers={"X-API-Key": self._settings.api_key.reveal()},
            )
            response.raise_for_status()

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        key = credentials.header("x-api-key")
        if key is None:
            return None
        if not compare_digest(key.encode(), self._settings.api_key.reveal().encode()):
            raise InvalidCredentials()
        return Identity(subject="orders-client", mechanism=self.name)


class ApiKeyInstaller(ConfiguredInstaller[ApiKeySettings]):
    section = "acme.api_key"
    settings_type = ApiKeySettings

    def __init__(self, settings: ApiKeySettings) -> None:
        super().__init__(settings)
        self._keys = ApiKeyAuthenticator(settings)

    def install(self, container: LoomContainer) -> None:
        container.register_instance(Authenticator, self._keys)

    def resources(self, container: LoomContainer) -> tuple[Resource, ...]:
        return (Resource(name="api-keys", manager=nullcontext, check=self._keys.verify_credential),)
```

One installer binds `Authenticator`; a later registration of the same key
replaces the earlier one, as for any container key.

With the installer in `shop.auth`, merge the following into the application
configuration. Add `shop.auth` alongside the packages that declare the routes.

```yaml
acme:
  api_key:
    api_key: "${secrets:shop_api_key}"
    verification_url: "https://keys.example.com/verify"
app:
  packages: [shop.orders, shop.auth]
  rest:
    auth:
      custom: true
```

Start the configured application with `create_app("config/app.yaml")`. A named
Lambda HTTP function can select the same binding with `trigger.auth.custom: true`.

- Use `register_instance` for a credential holder with a cheap, I/O-free
  constructor. A factory binding must use `scope=Scope.APPLICATION`.
- Use the resource's `check=` for startup verification and raise on failure.
  `readiness=` supplies a health probe. `loom deploy verify` composes the
  application and checks the authenticator's contract without opening resources.
- Every function that collects the installer resolves its settings and runs
  its startup resource check. This includes functions that select JWT and
  functions that run jobs.

`loom check --deploy` validates the selectors and the installer's configuration
as written, without resolving the key. The settings struct validates the key
length when the key is available. The startup resource check contacts the
verification endpoint with the resolved credential. After sealing the
container, composition requires an application-scoped binding when
`custom: true` is selected. Its `authenticate` must be declared with `async def`. A synchronous function that
returns an awaitable fails composition. JWT uses its own verifier regardless of
the binding. With neither selector the application authenticates no caller.
A single `auth` section can select at most one mechanism.

- `RequestCredentials` exposes headers (case-insensitive), path and peer address —
  and deliberately not the body, which would have to be buffered before deciding
  whether the caller exists at all.
- The mechanism alone says whether a credential was presented; loom never guesses it
  from a header. Return `None` when the request presents nothing it reads, and raise
  {class}`~loom.http.auth.errors.InvalidCredentials` when it presented a credential the
  mechanism refuses. A refusal can set `InvalidCredentials(www_authenticate=...)`
  to send a challenge specific to that refusal. Keep credentials, subjects and
  reasons for refusal out of the challenge. Clients see both the default and
  refusal-specific challenges on the wire. Varying them by account or failure
  reason can reveal private data or let callers probe which accounts exist
  and why verification failed. Use only public scheme parameters and generic
  error codes.
- `www_authenticate` supplies the mechanism's default challenge. Use a single ASCII
  [RFC 9110 §11.3 challenge](https://www.rfc-editor.org/rfc/rfc9110.html#section-11.3).
  Loom captures and validates it during composition. A missing or invalid value
  fails application startup. ASCII lets the same value pass through the ASGI
  response and Lambda's API Gateway adapter.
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

Everything else — `requires_roles`, `Caller()`, SQL role resolution — works unchanged,
because none of it knows what a token is.

### Where authentication is decided

The authentication middleware decides nothing: it leaves the request's caller on the
request, unverified. The route the router matched decides. A private REST,
documentation, health or metrics route is wrapped in its lock, which verifies the
caller before the framework resolves its path parameters, query or body, so a refused
request never learns whether its input was valid; a public route never asks. The SQL,
agent and A2A routes resolve nothing before their handler, so they ask the same lock on
its first line, before they read the body or look the agent up. Nothing compares paths outside the router, so the route that answers and
the decision cannot disagree, whatever a proxy prefixes.

The REST handler asks the lock again before it reads anything, so a route keeps its
answer when its wrapper is lost: `app.include_router(router)` copies the routes and
drops the wrapped app, so the refusal then comes from the handler, after FastAPI has
resolved the parameters it declares; `app.mount("/prefix", sub_app)` keeps the wrapper.

| Request to a private route | Answer |
| --- | --- |
| Nothing the mechanism reads | `401` with the mechanism's default challenge, `Bearer` for JWT |
| A credential the mechanism refuses (`InvalidCredentials`) | `401` with the refusal's challenge if supplied, otherwise the mechanism's default. JWT supplies `Bearer error="invalid_token"`. |
| The mechanism cannot decide (`AuthenticationUnavailable`) | `503`, no challenge |

Loom's exception handlers fill a missing `WWW-Authenticate` on any `401` they
serve, including a use-case failure or a raised `HTTPException(401)`. They use
the mounted mechanism's default, or `Bearer` when no mechanism is mounted.
An explicit challenge takes precedence, and RFC 9470 step-up responses use
`Bearer`. Hand-written routes that return `Response(status_code=401)` supply
their own header.

Every refusal carries the same message, so the answer is no oracle. The refusal is
logged at `INFO` as `loom.http.authentication_refused` with the method and the route
template, never the credential; an outage is logged at `WARNING` with its cause. The
mechanism is asked at most once per request, however many readers ask.

Each surface reads its own setting:

| Surface | Setting | Default |
| --- | --- | --- |
| REST routes | `public` on the route (or the operation of an auto-CRUD interface) | private |
| `/health` | `app.rest.health_public` | public |
| OpenAPI schema and documentation pages | `app.rest.docs_public` | public |
| Prometheus metrics | `observability.prometheus.public` | public |
| SQL endpoints | none: private whenever the application authenticates | private |
| Agent run, stream and health, A2A | `allow_anonymous` on the agent endpoint | private |

`exclude_paths` has been removed: an `app.rest.auth` or `app.rest.auth.jwt` section that
still names it fails at startup. Use the settings above instead.

A path loom is asked to lock that matches no route fails at startup too, so no surface
is left open by a mistyped path.

An agent that allows anonymous callers asks the mechanism too, once per request, so an
API key or a client certificate works like a bearer token. It runs as `ANONYMOUS` when
the mechanism reads nothing, and as the verified caller otherwise; a credential the
mechanism refuses answers `401` with the same challenge as on a private route,
and an unavailable mechanism answers `503`. Its health shows its `checks` to
a verified caller only.

The lock answers after routing, so a request to a path no route serves gets `404`, a
method the path does not serve `405`, and a path missing its trailing slash a `307`
redirect, before any credential is asked for. These answers tell an anonymous caller
which paths exist; this is accepted, since the route table is the application's public
shape and no response carries data from behind the lock.

Routes added to the application by hand are not locked by loom. A handler that needs
a caller asks the same lock on its first line:

```python
from loom.http.auth.middleware import RequestCaller


@app.get("/reports/{report_id}")
async def report(request: Request, report_id: str) -> Report:
    identity = await RequestCaller.from_scope(request.scope).identity_for(
        "/reports/{report_id}", is_locked=True
    )
    ...
```

In a deployed environment, an application that authenticates refuses to start while a
route added by hand is not declared (`loom.rest.E006`). List every such path, private or
public, once you have checked it:

```yaml
app:
  rest:
    custom_routes:
      - /reports/{report_id}
      - /status
```

A mounted application or router is listed by its mount path. The check runs at start-up,
not in `loom check`, because these routes exist only once the application is built. It
covers paths, not dependencies or middlewares, and it is a reminder, not a lock: it does not see a
route added after start-up, for example in the lifespan of an included router, and a server that
runs with its lifespan off skips it with the rest of loom's start-up.

A middleware of your own that wants the caller reads it with
`await RequestCaller.from_scope(scope).identity()`: it is verified once and kept for the
request, and is `ANONYMOUS` when the credentials verify no one. WebSocket scopes carry
no caller.

Deploy check `loom.rest.W001` reads `app.rest.docs_url`, `redoc_url`, and
`openapi_url` as written. A URL omitted from the configuration counts as
published, even when `docs_public: false` locks the pages or a null
`openapi_url` prevents them from being mounted. Set all three URLs to `null`
to withhold the schema and documentation, or set `app.rest.docs_public: false`
to serve them only to authenticated callers.

Deploy check `loom.rest.W003` reports enabled Prometheus metrics on a FastAPI
API when scrapes can be anonymous. Set `observability.prometheus.public` to
the boolean `false` to require credentials.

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

Within a use-case run, read the caller from `IdentityContext.current().effective`.
Middleware and hand-added routes read it with
`await RequestCaller.from_scope(scope).identity()`.

| Before | Now, inside a use-case run | Now, in a middleware or hand-added route |
|--------|-----|-----|
| `request.scope["state"]["jwt_claims"]["sub"]` | `IdentityContext.current().effective.subject` | `(await RequestCaller.from_scope(scope).identity()).subject` |
| `jwt_claims["email"]` | `IdentityContext.current().effective.attribute("email")` | `(await ...identity()).attribute("email")` |
| `jwt_claims.get("loom_roles", [])` | `IdentityContext.current().effective.roles` | `(await ...identity()).roles` |
| reading claims inside `execute()` | declaring `caller: Identity = Caller()` | not applicable |

Other renames in the same change:

- `auth: jwt` → `auth: identity`; `jwt` is no longer accepted.
- The `401` error code is now `unauthenticated`, matching `ErrorCode`.
  The response carries the applicable `WWW-Authenticate` challenge.
