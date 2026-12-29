# SQL API (ClickHouse)

`loom-kernel` provides an injectable `SqlQueryService` for running SQL through named,
config-driven connections, plus an **optional** generic REST endpoint
(`POST /sql/{connection}`). Every query carries one or more roles derived from the
caller's **verified JWT claims**, intersected with a per-connection allowlist and
applied as per-query settings, so roles never leak across queries sharing the
connection pool.

```{important}
Through the REST endpoint the roles come from the identity, never from the request
body: the body can only **narrow** what the claim already grants. The allowlist is the
ceiling of the connection — the last barrier, not a per-caller permission. Read
{ref}`sql-threat-model` before exposing the endpoint.
```

The first supported backend is ClickHouse. The `sql:` section is backend-agnostic:
each connection declares its `backend` explicitly.

---

## Install

```bash
pip install "loom-kernel[clickhouse]"
# and, if you authenticate the endpoint with the native JWT middleware:
pip install "loom-kernel[jwt]"
```

Minimum versions (enforced fail-closed at startup):

| Component | Minimum | Why |
|-----------|---------|-----|
| ClickHouse server | 24.4 | Per-query `role` HTTP parameter |
| `clickhouse-connect` | 0.9.2 | `role` as a per-query transport setting |

At startup the registry asserts driver support and runs a sentinel-role probe
(`SELECT 1` with a nonexistent role must be rejected with code 511). If the server
silently accepts the sentinel role, startup **aborts** — the server's role enforcement
is never assumed. A connection whose `allowed_roles` holds more than one role also
verifies that the driver can emit repeated `role` HTTP parameters (see
{ref}`sql-multi-role`); if it cannot, startup aborts instead of sending an invalid
single role.

---

## Configuration

Add a top-level `sql:` section. Absent section → zero changes: no connection is
opened and no route is mounted (`SqlQueryService` resolves to a null implementation
that raises an actionable `ConfigError` on first use).

```yaml
sql:
  connections:
    analytics:
      backend: clickhouse
      url: ${oc.env:CLICKHOUSE_ANALYTICS_URL}
      allowed_roles: [role_viz_reader, role_viz_sales]
      default_role: role_viz_reader
      readonly: true
      default_limit: 1000
      max_limit: 10000
      max_execution_time: 30
      max_sql_bytes: 262144
      connect_timeout: 10
      read_timeout: 60
      executor_threads: null
      pool:
        size: null
      settings: {}
      sql_endpoint:
        enabled: true
        auth: identity
        path: /sql/analytics
        include_in_schema: false
```

| Key | Meaning |
|---|---|
| `url` | Secret via env/SSM — never inline. |
| `allowed_roles` | Ceiling for the connection, never a per-caller permission: the effective roles are these intersected with the caller's verified roles claim. |
| `default_role` | Required if `sql_endpoint.enabled` and no allowlist. |
| `readonly` | Default: `readonly=1` on every query. |
| `max_execution_time` | Seconds. |
| `connect_timeout` | Seconds. |
| `read_timeout` | Seconds to send a query or receive its response. |
| `executor_threads` | Driver default when null. |
| `pool.size` | HTTP connections kept; driver default when null. |
| `settings` | Extra ClickHouse settings — can never override policy. |
| `sql_endpoint.enabled` | Opt-in (default false). |
| `sql_endpoint.auth` | Required to mount: `identity` or `external`. |
| `sql_endpoint.path` | Default: `/sql/{connection}`. |

The claim carrying the caller's roles belongs to the authentication mechanism, not
to the connection — it is declared once for the whole app and is **required**
whenever a mounted endpoint has a non-empty `allowed_roles`:

```yaml
app:
  rest:
    auth:
      jwt:
        audience: loom-api
        issuer: https://idp.example.com
        roles_claim: loom_sql_roles
```

`roles_claim` is the verified claim carrying the caller's roles.

Connections open inside the app lifespan and close on shutdown. A connection that
fails its startup probe aborts the whole app start (explicit fail-fast).

Three config rules make the unsafe shapes **unrepresentable** — they fail at parse or
at startup, never at request time:

| Rule | Why |
|------|-----|
| A mounted endpoint with a non-empty `allowed_roles` requires `auth: identity` | It is the only mode carrying a verified identity to bind the roles to |
| That endpoint also requires a mechanism that binds roles (for JWT, `app.rest.auth.jwt.roles_claim`) | Otherwise any authenticated caller could pick any allowlisted role |
| `auth: identity` requires an authentication mechanism, `app.rest.auth.jwt.audience` when that mechanism is JWT, and the mounted path verifies its caller before the body is read | An identity-bound role is worthless if tokens minted for another service are accepted, or if the path skips authentication altogether |

```{note}
A connection's address, credentials and transport keys (`url`, `username`,
`password`, `connect_timeout`, `read_timeout`, `executor_threads`,
`pool.size`) are `ClickHouseConnection`'s, the same keys the ETL's
`storage.clickhouse` and a streaming sink's `clickhouse` store (`stores.<name>`) take (see
ADR 0006 (`docs/architecture/adr/0006-hexagonal-layers.md`)). The SQL service bounds
the driver at 10 s / 60 s by default; the ETL and the sinks keep the driver's
own defaults (10 s / 300 s) unless they declare a bound. The sections stay
separate — interactive queries and pipelines rarely share a policy — so share
the DSN through a single environment variable when both point at the same cluster.

`send_receive_timeout` is now `read_timeout` and `pool_size` is now
`pool.size`; the old keys stop startup naming the new one.
```

### Query from a use case, as the caller

Two collaborators are always registered in the container (APPLICATION scope) and are
injected by constructor, like any other service:

| Collaborator | Roles come from | Use it for |
|--------------|-----------------|------------|
| `CallerBoundSql` | The verified identity ∩ `allowed_roles` | Anything done **on behalf of a caller** — the default |
| `SqlQueryService` | A `roles` argument written by the calling code | System work with **no caller**: a scheduled job, a migration, a health probe |

`CallerBoundSql` is the default because it is the only one whose privileges are decided
by the caller's own entitlements. It has no `roles` parameter in any form:

```python
from loom.core.identity import Identity
from loom.core.stores.sql import CallerBoundSql
from loom.core.use_case.markers import Caller
from loom.core.use_case.use_case import UseCase


class TopProductsUseCase(UseCase[Product, dict]):
    def __init__(self, sql: CallerBoundSql) -> None:
        self._sql = sql

    async def execute(self, identity: Identity = Caller()) -> dict:
        result = await self._sql.execute(
            "SELECT product, sum(amount) AS total FROM sales "
            "WHERE day >= {start:Date} GROUP BY product ORDER BY total DESC",
            connection="analytics",
            identity=identity,
            parameters={"start": "2026-01-01"},
            limit=100,
        )
        return {"rows": result.rows, "has_more": result.has_more}
```

```{warning}
The identity **must** be declared with `Caller()`. That marker is what makes the
executor inject the identity the transport verified. Written without it —
`async def execute(self, identity: Identity)` — it is an ordinary primitive parameter,
which the compiler binds from the `params` the calling code supplies: the caller then
picks its own identity, and with it the roles. On the agent path those `params` are
tool arguments the **model** writes, and `identity` would appear in the tool schema.
A query bound to a forged identity is not bound at all.
```

A caller holding no allowlisted role for that connection is refused with
`RolesNotBoundError` before the backend is touched — never run as `default_role`. So is
a connection with an empty `allowed_roles`: its only role is the shared one, which is
derived from nobody. Use `SqlQueryService` for that unbound work.

Parameters are always bound **server-side** (`{name:Type}` placeholders) — never
interpolated into the SQL string.

```{note}
`SqlQueryService.roles` takes a sequence: a query may carry several roles and runs with
the **union** of their privileges. Each one is validated against `allowed_roles`; a
single rejected role refuses the whole call instead of silently narrowing it. That
service applies **no identity binding**: the roles are whatever the calling code wrote,
bounded only by the allowlist. Identity binding is what `CallerBoundSql` and the REST
edge add on top.
```

---

## The REST endpoint

A connection mounts `POST /sql/{connection}` only with **double opt-in**:
`sql_endpoint.enabled: true` **and** an explicit `sql_endpoint.auth` value. Without
`auth`, the endpoint does not mount.

| `auth` value | Meaning |
|--------------|---------|
| `identity` | Requires a configured authentication mechanism — the built-in `app.rest.auth.jwt` section (with a validated `audience`) or `app.rest.auth.custom: true` with an `Authenticator` [bound by an installer](identity.md#a-mechanism-of-your-own); startup fails with `ConfigError` otherwise. The only mode that can bind roles to an identity |
| `external` | Explicit acknowledgement that the operator provides authentication in front of the app. No identity the framework can read, therefore no allowlist: single-role endpoint only |

`auth` decides **who gets in**; the authentication mechanism decides **what they may
become** once in — for JWT, through `app.rest.auth.jwt.roles_claim`.

Request body — backend settings are rejected by schema:

```json
{
  "sql": "SELECT id, name FROM products ORDER BY id",
  "roles": ["role_viz_reader"],
  "parameters": {"start": "2026-01-01"},
  "limit": 100,
  "offset": 0
}
```

`roles` is optional and can only **narrow**: it must be a subset of the roles the
verified claim already grants. Omitting it runs the query with all of them. Asking for
a role the identity does not hold is a 403, even if the role is allowlisted.

### Response envelope

Every query returns the same tabular envelope (`SqlQueryResult`):

```json
{
  "columns": [
    {"name": "id", "type": "UInt64"},
    {"name": "name", "type": "String"}
  ],
  "rows": [[1, "widget"], [2, "gadget"]],
  "row_count": 2,
  "limit": 100,
  "offset": 0,
  "has_more": false,
  "elapsed_ms": 12.4
}
```

Column types are the native backend names. Serialization covers
datetime/date/UUID/Decimal natively, IPv4/IPv6 as strings, `bytes` as base64, and a
documented `str()` fallback for exotic types — a result never produces a bodyless 500.

### Pagination

- Effective limit: `min(limit or default_limit, max_limit)`; the executor fetches
  `limit + 1` rows to compute `has_more` and trims the extra row.
- `offset` skips rows; both are applied as native query settings — the SQL text is
  never rewritten.
- Backstop: `max_result_rows = max_limit + 1` with `result_overflow_mode='throw'` —
  oversized results fail loudly instead of truncating silently.

```{warning}
Stable pagination requires an explicit `ORDER BY` in your SQL. Each page re-executes
the query; without a deterministic order, rows can repeat or disappear between pages.
```

### Errors

Errors use the standard framework body (`detail.code`, `detail.message`,
`detail.trace_id`):

| Status | When |
|--------|------|
| 400 | Body that is not well-formed JSON (syntax error, bytes that are not UTF-8, nesting too deep to decode, empty) — `code: bad_request`, fixed message, the body is never echoed |
| 401 | Missing, expired or otherwise invalid token (emitted by the JWT middleware, before the endpoint) |
| 404 | Unknown connection name |
| 403 | The verified identity grants no allowed role, the body asks for a role the identity does not hold, or the role is outside the allowlist |
| 422 | SQL rejected by the backend (its error code only), well-formed body that does not fit the schema, or SQL larger than `max_sql_bytes` |
| 500 | Backend unreachable — generic message, no URL leaked |

Every 403 caused by identity binding carries the same generic message on purpose (no
oracle telling an attacker which part of their token failed); the precise reason —
connection, subject, mechanism and cause — is logged server-side at WARNING.

---

## Role model and grants

The policy is fail-closed and resolves in this order for a request reaching a mounted
endpoint whose app declares a `roles_claim`:

1. **Identity.** No verified claims in the request → 403. The claim must be a string
   or a list of non-empty strings; absent, empty or otherwise typed → 403. Nothing is
   coerced.
2. **Intersection.** The authorized set is the claim values ∩ `allowed_roles`. Roles
   the caller claims but the connection does not allow are dropped; if nothing
   survives → 403. `default_role` is **never** a fallback here.
3. **Narrowing.** A `roles` list in the body must be a subset of the authorized set;
   anything else → 403. Absent, it runs with the whole authorized set.
4. **Allowlist, again.** The service re-validates every effective role against
   `allowed_roles` before the executor is touched — the last barrier, independent of
   how the roles were resolved.
5. The effective roles are sent as per-query settings — nothing leaks from one query
   to the next across the shared connection pool.

The invariant, stated once: **identity and body may only ever restrict the set of
roles, never widen it.**

Connections used directly from a use case (no HTTP) skip steps 1-3: there is no
identity to bind, and `allowed_roles` plus `default_role` are the whole policy.

Provision ClickHouse with exactly these statements per data role and connection user:

```sql
-- The data ROLE needs:
GRANT SELECT ON <db>.* TO <role>;
-- (SHOW TABLES/COLUMNS only if callers need introspection without SELECT)

-- The connection USER needs:
GRANT <role> TO <user>;                 -- one per allowlisted role
ALTER USER <user> DEFAULT ROLE NONE;    -- no privileges when no role is applied
```

| Principal | Grant | Purpose |
|-----------|-------|---------|
| Data role (`role_viz_reader`, ...) | `GRANT SELECT ON <db>.*` | Read the data it exposes |
| Connection user | `GRANT <role> TO <user>` per allowlisted role | May activate exactly the allowlisted roles |
| Connection user | `ALTER USER ... DEFAULT ROLE NONE` | Fail-closed: no privileges without an explicit role |
| Startup probe | — | Needs no grant (sentinel role must not exist) |

Note the direct consequence of row two: the connection user must hold **every**
allowlisted role for any of them to be assumable, so ClickHouse alone would happily
grant a caller the most privileged role it is asked for. What stops that is the claim
binding above, not the server. Keep the allowlist as small as the roles your identity
provider actually issues.

---

(sql-multi-role)=

## Several roles in one query

A caller whose claim grants more than one role runs each query with the **union** of
their privileges — ClickHouse activates every role sent with the query:

```json
{"sql": "SELECT * FROM sales JOIN customers USING (id)", "roles": ["role_sales", "role_crm"]}
```

Mechanically, roles travel as **repeated HTTP parameters** (`role=a&role=b`); a
comma-joined value is read as a single role name and rejected with code 511.

```{note}
`clickhouse-connect` 0.15.1 (and upstream `main`) builds the request URL with
`urlencode(params)` without `doseq=True`, so a sequence value would be sent as its
Python repr. The driver boundary
(`loom.stores.clickhouse._client`) rebinds that encoder to the `doseq=True` variant:
output is byte-identical for the scalar settings the driver builds today and only
sequences change — and their current encoding is invalid anyway. A startup check
(`ConfigError`) and a unit test pinning the patch point make sure the workaround can
never degrade silently, and it is removed as soon as upstream encodes lists correctly.
```

Single-role connections never depend on that workaround: one role is sent as a plain
scalar, exactly as before.

---

(sql-threat-model)=

## Threat model

```{danger}
**`allowed_roles` is the ceiling of the connection, not a per-caller permission.**
What makes it safe is the identity binding described here. Read this section in full
before mounting the REST endpoint.
```

### What the framework now guarantees

**1. Roles come from a verified identity.** The JWT mechanism verifies signature,
`exp`/`nbf`, `sub` and the configured `aud`/`iss`, then projects the claims onto an
{class}`~loom.core.identity.Identity` — roles from `roles_claim`, string
claims as attributes. The endpoint intersects the roles that identity holds with
`allowed_roles`. The request body cannot select a role: it can only narrow the result.
A caller holding no allowlisted role gets a 403 — never `default_role`. Swapping the
mechanism changes nothing here: the endpoint sees an identity, not a token.

**2. The unsafe shapes are unrepresentable.** A mounted endpoint with a non-empty
allowlist and an auth mode other than `identity` fails at config parse; the same
endpoint without a role-binding mechanism or without `audience` under JWT fails at
startup. Every SQL endpoint of an authenticated application verifies its caller
before it reads the body, whatever its path. There is no runtime path into the old
behaviour.

**3. `audience` is mandatory.** Without a validated `aud`, any token signed by the same
key — including one minted for a different service, carrying its own idea of a roles
claim — would be accepted and could name your ClickHouse roles.

**4. Auditability.** Each request emits a span labelled with the effective `roles` and
the `mechanism`; denials are security events, logged at WARNING with connection, subject,
mechanism and cause (per OWASP). The spans are operational and never name the subject.
`CallerBoundSql` opens a span of its own for every query it accepts, carrying the same
`roles` and `mechanism` labels. It is a different span from the endpoint's,
under a narrower scope and its own name, so a use case acting on behalf of a caller is
auditable on the same terms rather than through the same record.

**Where this comes from.** Measured on ClickHouse 25.3 with a single credential and
only the `role` parameter changed: the default role returned 497 `ACCESS_DENIED`, while
`role=role_viz_reader` returned 1,171,206 rows from a table holding PII. When `role`
travelled in the request body, that was one JSON edit away for any bearer of any valid
token.

### What is still on you

**1. The claim is only as good as its issuer.** The framework verifies the signature
and the audience; it cannot tell whether your identity provider was right to put
`role_viz_sales` in that token. Issue the claim from the same system that owns the
business authorization, and keep token lifetimes short — verification is stateless, so
a role revoked at the IdP stays usable until the token expires.

**2. Authentication is not authorization.** Each SQL route locks itself: it refuses a
caller without valid credentials before it reads the body. A valid token reaches every
mounted SQL route; what it can *do* there is bounded per route by that connection's
allowlist ∩ the claim, but which callers may reach a connection at all is not decided
per caller.

**3. ClickHouse is the floor, not the ceiling.** The server rejects unknown roles (511
`UNKNOWN_ROLE`) and non-granted roles (512 `SET_NON_GRANTED_ROLE`), which protects
against typos and role injection. It cannot distinguish callers: the connection user
holds every allowlisted role by design. Identity separation exists only because the
framework applies the intersection above.

**4. The unbound path is still reachable.** `SqlQueryService` remains registered, and
its `roles` argument is bound to nobody: a use case that injects it queries with any
allowlisted role, whatever its caller holds. That is the point — system work has no
caller — but nothing stops it being injected where `CallerBoundSql` belongs. Treat the
choice as a review item: inside a request or an agent tool, the bound one is the answer.

**5. `allowed_roles` should list composite roles**, one per exposed profile, not
individual data roles — so the union any caller can reach matches a declared profile.

```yaml
app:
  rest:
    auth:
      jwt:
        audience: loom-analytics
        issuer: https://idp.example.com
        roles_claim: loom_sql_roles

sql:
  connections:
    analytics:
      backend: clickhouse
      url: ${oc.env:CLICKHOUSE_ANALYTICS_URL}
      allowed_roles: [role_api_viz, role_api_sales]
      sql_endpoint:
        enabled: true
        auth: identity
```

`roles_claim` is what each caller may use. `allowed_roles` is the ceiling of the connection.

Without an identity provider that can issue the claim, the single-role shape stays
valid and needs no binding: `allowed_roles: []` plus a fixed `default_role` runs every
caller with exactly one role — no escalation, and no per-caller distinction either.
The binding is decided **per connection**: a single-role connection keeps working
unchanged in an application that also serves a multi-role one.

---

## Hardening

- **Never expose the endpoint without authentication.** The `auth` field is
  mandatory to mount; `external` is an explicit acknowledgement, not a bypass. At
  mount time the `loom.http.sql_endpoint_mounted` log record gives the route, the
  connection name, and whether roles are bound to the caller.
- **Keep the allowlist to the roles your IdP actually issues.** It is the ceiling of
  what any claim can unlock on that connection: a role nobody should reach through
  HTTP does not belong in it (see {ref}`sql-threat-model`).
- **Issue the roles claim from the system that owns the authorization**, and keep
  token lifetimes short: verification is stateless, so a revoked role remains usable
  until the token expires.
- **No SOURCES grants for the connection user.** Table functions such as `url()`,
  `s3()`, `remote()`, `mysql()` and `postgresql()` enable SSRF and data exfiltration
  even under `readonly=1`. Do not grant them.
- **No broad `system.*` access.** Introspection tables leak topology, settings and
  query history.
- **Keep `DEFAULT ROLE NONE`** on the connection user so a query without an applied
  role has no privileges.
- **`readonly: true` is the default.** Deploy check `loom.rest.W005` names
  FastAPI connections with an enabled SQL endpoint over a writable connection.
  Run `loom check --deploy` to inspect the written settings. For writable
  connections the driver runs with `query_retries=0` to avoid re-executing
  non-idempotent statements.
- **Credentials via `${oc.env:...}` / SSM / Secrets Manager** — never inline. The
  password is redacted from logs, reprs and errors; SQL is never logged, nor
  its parameters.
- **Rate limiting is the operator's responsibility** (reverse proxy / API gateway).
- Minimum versions: ClickHouse ≥ 24.4 and `clickhouse-connect` ≥ 0.9.2 — older
  combinations fail the startup probe.

---

## Authentication

`sql_endpoint.auth: identity` requires an authentication mechanism. Any
{class}`~loom.http.auth.abc.Authenticator` satisfies it — see
{doc}`identity` for a non-JWT one. The batteries-included mechanism is the
framework's native stateless JWT, configured under `app.rest.auth.jwt`:

```yaml
app:
  rest:
    auth:
      jwt:
        secret: ${secrets:jwt}   # a Secret: no repr, log or dump shows it
        algorithms: [HS256]
        audience: loom-api            # required in a deployed environment (loom.rest.E002)
        issuer: https://idp.example.com  # required in a deployed environment (loom.rest.E003)
        leeway_seconds: 0             # at most 300
        accepted_types: []            # e.g. [at+jwt] for an RFC 9068 identity provider
        required_claims: {}           # e.g. {token_use: access} for Cognito
        subject_claim: sub            # the claim that names the caller
        roles_claim: loom_sql_roles
```

| Key | Meaning |
|---|---|
| `secret` | HS secret, read by its name: `${secrets:<name>}`, kept in SSM, Secrets Manager or a `file`. |
| `jwks_url` | Where the identity provider publishes its public keys; see [With the keys an identity provider publishes](identity.md#with-the-keys-an-identity-provider-publishes). |
| `algorithms` | The one HS algorithm, or the algorithms accepted with `jwks_url` or shared by PEM-text public keys; `none` always rejected. |
| `audience` | Required by any `sql_endpoint` with `auth: identity`. |
| `issuer` | Checked against `iss` when set; a deployed API must set it (deploy check `loom.rest.E003`). |

For RS*/PS*/ES*/EdDSA the alternative is one public key per key id, each with its own
algorithm and no `algorithms` list: `public_keys: {"2026-08": {alg: EdDSA, pem: "${secrets:jwt_2026_08}"}}`.

- **Stateless** — signature, `exp` and the subject claim (both required) plus `nbf`, and `aud`/`iss`
  when configured, are verified per request. No Redis or server-side session store is
  needed; early token revocation is out of scope.
- **The subject claim is mandatory** (`sub`, unless `subject_claim` names another). A token
  without a subject carries no identity to authorize
  against, nor to audit afterwards, so it is rejected with 401.
- Exactly one of `secret` (HS*), `public_keys` (RS*/PS*/ES*/EdDSA,
  keyed by key id) or `jwks_url` must be set, and each algorithm must fit its key — validated
  fail-fast at startup, except the keys behind `jwks_url`, which are checked when read.
- **`secret` is a `Secret`.** A repr, a log line and `dump_config` show `***`, and an
  encoder that does not know the type refuses it rather than publishing the key that
  both verifies *and* signs. A plain string is refused when the config is built.
  Public keys are safe to inline because they only verify.
- With `public_keys` or `jwks_url`, the key is chosen by the token's `kid` header, never by trying
  each key in turn: exhaustive trial would decouple every algorithm from its key
  family, which is what makes algorithm confusion impossible here. A token with no
  `kid` verifies only when a single key is configured, so a rotation overlap needs the
  issuer to stamp one.
- On success the verified claims are projected onto an
  {class}`~loom.core.identity.Identity` published for the request; on failure
  the response is a 401 with the standard error body, a `WWW-Authenticate` challenge
  and no hint about the cryptographic reason. Read the caller in a use case with
  `Caller()` or `IdentityContext.current().effective`. Both expose the verified identity.
- **The identity roles are consumed** by the SQL endpoints when `roles_claim` is set:
  that is where an authenticated caller becomes a set of ClickHouse roles
  ({ref}`sql-threat-model`).
- When the section is present, every route verifies its caller unless it is declared
  public ([Where authentication is decided](identity.md#where-authentication-is-decided));
  a SQL endpoint is never public. A missing `pyjwt` extra fails at startup with an
  install hint, so the API never starts silently unauthenticated.
- `audience` is **required** by any `sql_endpoint` with `auth: identity` (startup fails
  otherwise): without a validated `aud`, any token signed by the same key is accepted
  whatever it was issued for, and could carry the roles claim. Set `issuer` too when
  several issuers share the key material.

### Example token

```json
{
  "sub": "svc-reporting@example.com",
  "aud": "loom-api",
  "exp": 1785600000,
  "loom_sql_roles": ["role_api_viz"]
}
```

The claim may also be a single string (`"loom_sql_roles": "role_api_viz"`). Anything
else — a number, an object, a list holding non-strings — is refused with 403 rather
than coerced.
