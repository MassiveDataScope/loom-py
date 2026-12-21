# Role-based authorization

{class}`~loom.core.identity.Identity` says *who* is calling. `loom.core.authz` answers
the next question, *may they do this here?*, without deciding for you what "here"
means. Your product declares its permissions and roles in code, stores who holds which
role where, and asks pure functions for decisions.

```{contents}
:local:
:depth: 2
```

---

## The model

| Piece | Lives in | What it is |
|-------|----------|------------|
| {class}`~loom.core.authz.Permission` | your code | a capability, such as `"catalog.read"` |
| {class}`~loom.core.authz.Role` | your code | a named set of permissions |
| {class}`~loom.core.authz.RoleCatalog` | your code | every permission and role, validated once |
| {class}`~loom.core.authz.Scope` | your data | where a grant applies: a path of segments |
| {class}`~loom.core.authz.Grant` | your database | subject + role **name** + scope, optionally until an instant |

A grant stores the role's name, never its permissions, so changing a role in code
changes what every stored grant of it allows. The token only identifies the caller;
it never carries permissions.

loom implements Core RBAC (ANSI/INCITS 359) without role hierarchies or
separation-of-duty constraints; hierarchy is expressed through permission sets, and
separation of duty belongs to the product.

## Scopes are paths

loom gives the segments no meaning. A product with workspaces, projects and datasets
might use `Scope.from_segments("acme")`, `Scope.from_segments("acme", "billing")` and
`Scope.from_segments("acme", "billing", "invoices")`; another might put a region first. A grant on a
scope reaches that scope and everything below it, and nothing else:

| grant on \ access to | `/` | `/W` | `/W/x` | `/W/x/y` | `/W/z` | `/V` |
|---|---|---|---|---|---|---|
| `/` (`Scope.root()`) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `/W` | — | ✓ | ✓ | ✓ | ✓ | — |
| `/W/x` | — | — | ✓ | ✓ | — | — |
| `/W/x/y` | — | — | — | ✓ | — | — |
| `/V` | — | — | — | — | — | ✓ |

The root is where operators of the whole product hold their roles. Segments are
non-empty and may not contain `/`, so `str(scope)` (`/`, `/acme/billing`) is
unambiguous. {meth}`~loom.core.authz.Scope.parse` reads it back, and that text form is
stable, so it is what you store in a grants table.

## Declaring roles

```python
from loom.core.authz import Permission, Role, RoleCatalog

READ = Permission("catalog.read")
RUN = Permission("jobs.run")
MANAGE = Permission("members.manage")
EDIT_ANY = Permission("entries.edit_any")

CATALOG = RoleCatalog(
    [READ, RUN, MANAGE, EDIT_ANY],
    [
        Role("viewer", {READ}),
        Role("operator", {READ, RUN}),
        Role("admin", {READ, RUN, MANAGE}),
        Role("helpdesk", {READ, MANAGE}),
        Role("supervisor", {READ, EDIT_ANY}),
    ],
)
```

The catalog refuses a duplicate role name and a role that uses a permission you did not
declare, and every decision refuses a permission the catalog does not declare
({class}`~loom.core.authz.UnknownPermissionError`), so a typo fails loudly rather than
silently denying. Roles only add:
there are no negative permissions, and holding two roles gives their union.

## Deciding

```python
from loom.core.authz import Grant, Scope, SubjectGrants

grants = [
    Grant("ada", "viewer", Scope.from_segments("acme")),
    Grant("ada", "operator", Scope.from_segments("acme", "billing")),
]

subject = SubjectGrants(CATALOG, grants)
subject.decide(READ, Scope.from_segments("acme", "billing", "invoices"))  # allowed
subject.decide(RUN, Scope.from_segments("acme"))  # denied
subject.decide(READ, Scope.from_segments("globex"))  # denied
```

{meth}`~loom.core.authz.SubjectGrants.decide` never touches a database or reads a clock. It denies unless
some grant names a role that includes the permission on a covering scope. The
{class}`~loom.core.authz.Decision` it returns names that grant for your audit log; when
several grants allow, it names the one on the deepest scope (then the first by role name
and subject, then the longest-lived), so the log does not depend on the order your store returned the rows in.
A stored grant whose role the code does not declare allows nothing.

To filter a listing, ask once for the outermost scopes and test each item by prefix:

```python
reachable = subject.scopes_with(READ)  # frozenset({Scope.from_segments("acme")})
visible = [item for item in items if any(scope.covers(item.scope) for scope in reachable)]
```

## Time-bound grants

Privileged and temporary access, such as an on-call operator or a contractor, should end
on its own rather than wait for someone to remember to revoke it. Give the grant a
timezone-aware `expires_at` and pass the decision instant as `now=` when constructing {class}`~loom.core.authz.SubjectGrants`:

```python
from datetime import UTC, datetime, timedelta

now = datetime.now(UTC)
on_call = [
    Grant("ada", "operator", Scope.from_segments("acme"), expires_at=now + timedelta(hours=8))
]

at = Scope.from_segments("acme")
SubjectGrants(CATALOG, on_call, now=now).decide(RUN, at)  # allowed
SubjectGrants(CATALOG, on_call, now=now + timedelta(hours=8)).decide(RUN, at)  # denied
```

A grant is alive while `now` is before `expires_at`; from that instant on it counts as
absent: it allows nothing, {meth}`~loom.core.authz.SubjectGrants.scopes_with` leaves its scope out, and
{meth}`~loom.core.authz.SubjectGrants.can_grant` and {meth}`~loom.core.authz.SubjectGrants.can_revoke` give the
granter no power through it. loom still reads no clock, so the caller chooses `now` and a
test can pin it. Grants without `expires_at` never need `now`; if any grant passed in
can expire and `now` is missing, constructing `SubjectGrants` raises `ValueError`.
A naive `expires_at` or `now` also raises `ValueError`. Revoking a grant that has already expired
follows the usual rules.

## Nobody grants more than they hold

{meth}`~loom.core.authz.SubjectGrants.can_grant` takes the permission that allows assigning roles at all
(`delegate=`, here `members.manage`) and requires two things on the target scope: the
granter holds `delegate`, and the granter holds every permission of the role being handed
out. The answer lists whatever is missing.

```python
from loom.core.authz import SubjectGrants

manager = SubjectGrants(CATALOG, [Grant("bob", "admin", Scope.from_segments("acme"))])
manager.can_grant("operator", Scope.from_segments("acme", "billing"), delegate=MANAGE)  # allowed
manager.can_grant("admin", Scope.root(), delegate=MANAGE)  # denied

support = SubjectGrants(CATALOG, [Grant("eve", "helpdesk", Scope.from_segments("acme"))])
support.can_grant("admin", Scope.from_segments("acme"), delegate=MANAGE).missing_permissions
# frozenset({Permission("jobs.run")})

operator = SubjectGrants(CATALOG, [Grant("ola", "operator", Scope.from_segments("acme"))])
operator.can_grant("viewer", Scope.from_segments("acme"), delegate=MANAGE).missing_permissions
# frozenset({Permission("members.manage")})
```

Holding `members.manage`, as `helpdesk` does, is not enough to promote someone to `admin`,
and holding a role is not enough to hand it out. Revoking needs exactly what granting
would ({meth}`~loom.core.authz.SubjectGrants.can_revoke`); a stored grant of a role the code does not
declare allows nothing, so removing it needs `delegate` only. Asking to grant an
undeclared role raises {class}`~loom.core.authz.UnknownRoleError`.

## Where grants come from

Anything with an `async def grants_for(self, subject: str)` method is a
{class}`~loom.core.authz.GrantSource`: a SQL table, a cache in front of it, a file.
loom does not store, cache or invalidate grants; that is your product's policy.
{class}`~loom.core.authz.InMemoryGrantSource` serves tests and examples.

```python
from loom.core.authz import InMemoryGrantSource, SubjectGrants

source = InMemoryGrantSource(grants)
subject = SubjectGrants(CATALOG, await source.grants_for(identity.require_subject()))
decision = subject.decide(READ, scope)
```

## Roles as data

A product that keeps its role composition outside code declares each role as a
{class}`~loom.core.authz.RoleSpec`: the permission names it adds and the roles it
extends. {meth}`~loom.core.authz.RoleCatalog.from_specs` flattens the extensions:

```python
from loom.core.authz import RoleCatalog, RoleSpec

SPEC_CATALOG = RoleCatalog.from_specs(
    [READ, RUN, MANAGE],
    {
        "viewer": RoleSpec(permissions=frozenset({"catalog.read"})),
        "operator": RoleSpec(permissions=frozenset({"jobs.run"}), extends=("viewer",)),
        "admin": RoleSpec(permissions=frozenset({"members.manage"}), extends=("operator",)),
    },
)
```

Each role holds the union of its own permissions and those of every role it extends, so
this catalog equals one built by hand from the flattened roles. Building fails with
`ValueError` naming the role and the cause:

| Cause | Example |
|---|---|
| a cycle | `viewer` extends `admin`, which extends `viewer` |
| an unknown base | `extends=("veiwer",)` |
| an undeclared permission | `permissions=frozenset({"catalog.write"})` |

loom reads no file. The product parses its own format, per environment if it wants, and
passes the specs.

### Catalog digest

{meth}`~loom.core.authz.RoleCatalog.digest` returns a SHA-256 over the sorted
`role:perm,perm` lines of the catalog. It does not depend on declaration order and
changes with any permission of any role, custom roles included. Record it next to a
deployment, or compare it in CI, to notice a catalog that changed between environments.

```python
CATALOG.digest()
```

## Custom roles

{meth}`~loom.core.authz.RoleCatalog.compose` adds roles defined by a product's
administrators to a fixed base catalog, under rules the product sets in
{class}`~loom.core.authz.CompositionRules`. Every field is required:

| Field | Meaning |
|---|---|
| `custom_prefix` | prefix of every custom role name |
| `may_extend_base` | whether a custom role may extend a base role at all |
| `non_extensible` | base roles no custom role may extend |
| `ceiling` | the most a custom role may hold; never `None` |

The ceiling is the creator's effective permissions at the scope where the role is
created, so nobody defines a role above what they hold:

```python
from loom.core.authz import CompositionRules, RoleSpec, Scope, SubjectGrants

at = Scope.from_segments("acme")
creator = SubjectGrants(CATALOG, creator_grants)
ceiling = frozenset(
    permission for permission in CATALOG.permissions if creator.decide(permission, at)
)
rules = CompositionRules(
    custom_prefix="custom:",
    may_extend_base=True,
    non_extensible=frozenset({"admin"}),
    ceiling=ceiling,
)
effective = RoleCatalog.compose(
    CATALOG,
    {"runner": RoleSpec(permissions=frozenset({"jobs.run"}), extends=("viewer",))},
    rules,
    namespace="acme",
)
effective.role("custom:acme/runner")
```

The effective name of a custom role is `f"{custom_prefix}{namespace}/{name}"`. The
`namespace` names where the role is defined, so two boundaries that each create a
`runner` obtain two different roles and neither can be granted in the other. The base
roles are kept unchanged. Composition fails with `ValueError` naming the offender when:

- `namespace` or a custom name is empty or contains `/`;
- a custom role uses a permission the base catalog does not declare;
- a custom role, once flattened, holds a permission outside `ceiling`;
- a custom role extends a base role while `may_extend_base` is false, or extends a role
  in `non_extensible`;
- an effective name collides with a base role.

loom does not persist custom roles; storing, caching and auditing them is the product's
job. Grant a custom role by its effective name and decide with the effective catalog.

### Editing a granted custom role

Changing the permissions of a custom role changes what every existing grant of it
allows. Before applying the edit, check every holder's grant against the new catalog
with the editor's grants, and refuse on any failure (obligation P3):

```python
from loom.core.authz import SubjectGrants

editor = SubjectGrants(new_catalog, editor_grants)
for grant in holders_of_role:
    check = editor.can_grant(grant.role, grant.scope, delegate=MANAGE)
    if not check:
        raise PermissionError(
            f"edit refused on {grant.scope}: missing {sorted(check.missing_permissions)}"
        )
```

## The authorization policy

A product publishes what loom needs to decide, delegate and elevate as an
{class}`~loom.core.authz.policy.AuthzPolicy`: `catalog`, `delegate` (the permission
{meth}`~loom.core.authz.SubjectGrants.can_grant` and {meth}`~loom.core.authz.SubjectGrants.can_revoke` require of a
granter) and `elevations` (elevable scope name to permission):

```python
class LedgerAuthz:
    catalog = CATALOG
    delegate = MANAGE
    elevations = {"clerk": EDIT_ANY}
```

Register it under the `loom.authz` entry point group, as the object or a factory that
returns it:

```toml
[project.entry-points."loom.authz"]
ledger = "ledger.authz:LedgerAuthz"
```

{attr}`~loom.composition.project.Project.authz_policy` loads the first entry once per
project during serial startup. Composition validates that authorization policy through its store elevation sink, when
present, and gives each injected `ElevableScope` the same policy. Tests can supply an entry with
`InstalledEntryPoints.with_entries(...)` and pass the result to `Project.load(installed=...)`.
{meth}`~loom.core.stores.elevation.ScopedElevationSink.validate_elevations` raises `ConfigError` when
`elevations` names a scope that no compiled model declares, or one that is not elevable.
It also raises `ElevableScopeInSeveralStores`
(`ElevationErrorCode.ELEVABLE_SCOPE_IN_SEVERAL_STORES`) when a scope that is elevable, or
named in `elevations`, is declared by two or more stores: an elevation must reach exactly
one store. A shared scope that is never elevated stays allowed. The composition calls it
at startup with the compiled scoped tables of every store whose `schema.mode` is
`external` on Postgres, with or without a configured authorization policy: without one, only the
one-store rule applies. It remains available for programmatic use.

## Elevating a write scope

For a table configured with an elevable, write-only owner scope, the boundary
might be an account. Everyone inside the boundary can read every row, and each
caller can modify only their own rows. When the product's authorization returns
a `Decision` allowing broader writes, the use case can ask loom to let this
execution write other owners' rows within that boundary. See [Row-scoped tables](postgres-rls.md#row-scoped-tables).

Declare each write scope the use case may elevate with `Elevable` in its constructor.
In this example, `grants` contains a supervisor grant covering `account_id`. The injected
{class}`~loom.core.authz.ElevableScope` uses that decision to set
`loom.scope.clerk.any` for the execution.

```python
from uuid import UUID

from loom.core.authz import ElevableScope, Scope, SubjectGrants
from loom.core.use_case import Elevable, UseCase


class EditOthersEntries(UseCase[Entry, None]):
    def __init__(self, clerk: ElevableScope = Elevable("clerk")) -> None:
        self._clerk = clerk

    async def execute(self, account_id: UUID) -> None:
        at = Scope.from_segments(account_id)
        decision = SubjectGrants(CATALOG, grants).decide(EDIT_ANY, at)
        await self._clerk.elevate(decision, at=at)
```

`Elevable` is constructor-only. The declaration makes the elevation visible in
the signature. Authorization comes from the `Decision` and the permission the
product maps to that scope.

Startup raises `DependencyGraphError` if a read-only use case declares an
elevation directly in its constructor. If a read-only execution reaches an
elevation through another service, or the invocation forces read-only,
`ElevableScope.elevate` raises `ReadOnlyElevation` at call time.

`ElevableScope.elevate(decision, *, at, catalog=None)` can raise the following errors.

| Error | Cause |
|---|---|
| `InvalidUse` | no use-case execution is running |
| `ReadOnlyElevation` | the execution is read-only: elevable scopes are write-only; a read-only execution cannot write, and its per-call sessions would autocommit with the flag on |
| `ConfigError` | no authorization policy is configured, or `scope` is not in `AuthzPolicy.elevations` |
| `PermissionError` | the decision is denied, its grant's role is not in `catalog.roles_with(elevations[scope])`, or its grant's scope does not cover `at` |

`catalog` defaults to `AuthzPolicy.catalog`; a product with custom roles passes its
effective catalog.

### One execution, no more

The executor opens an elevation frame for every use-case execution, around the pipeline
and the commit or rollback of its unit of work. The frame decides how long an elevation
lives:

- the flag is transaction-local: the session-settings provider emits `'on'` in every
  transaction that begins while the frame holds the scope, and `''` otherwise;
- elevating after a read in the same unit of work also flags the open transaction of the
  store that declares the scope, and no other store's, through the executor's elevation
  sink, {class}`~loom.core.stores.elevation.ScopedElevationSink`. The composition
  registers it once, over every store whose wiring exposes an elevation
  ({class}`~loom.stores.sqlalchemy.rls.SQLAlchemyStoreElevation` in `external`
  mode on Postgres); a kernel built by hand registers an `ElevationSink` through one of its
  `modules`. Elevating from a task other than the execution's own (a `gather` child)
  while the scope's store is enlisted raises
  {class}`~loom.core.errors.ScopeOwnershipError` and elevates nothing;
- an elevation is never inherited. Invoking another use case after calling
  `ElevableScope.elevate` in the same execution raises
  {class}`~loom.core.errors.NestedElevation`. Call the method inside the nested use
  case or dispatch a job, which runs after the execution ends.
- a nested execution that elevates clears on exit what it added; when that clearing
  fails, the session is invalidated and the nested execution raises the failure (the
  invalidation's own, chained from it, when that fails too). The invocation then commits
  nothing, in any store, even when a parent use case catches that error: it fails with
  the clearing failure, so no flag outlives the execution that set it;
- a task spawned during the execution shares the frame and loses the elevation when the
  execution ends;
- post-commit actions and the next execution on the same pooled connection are not
  elevated.

### Elevate only at the boundary

{meth}`~loom.core.authz.ElevableScope.elevate` checks that the decision's grant
covers `at`. The flag opens every row of the elevable scope within the session's
boundary. Call `ElevableScope.elevate` only with a decision evaluated at the scope
of that boundary (obligation P2). A decision taken on a narrower scope would open
more than it justifies.
