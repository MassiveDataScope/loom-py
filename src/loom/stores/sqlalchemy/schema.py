from __future__ import annotations

from collections import deque
from collections.abc import Callable, Generator, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from enum import Enum
from inspect import getattr_static
from itertools import chain
from typing import Any, Final, cast

import msgspec
from sqlalchemy import (
    JSON,
    REAL,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Constraint,
    Date,
    DateTime,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
    Text,
    Time,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY as PG_ARRAY
from sqlalchemy.dialects.postgresql import INET as PG_INET
from sqlalchemy.dialects.postgresql import JSONB as PG_JSONB
from sqlalchemy.dialects.postgresql import TSVECTOR as PG_TSVECTOR
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import registry as sa_registry
from sqlalchemy.sql.naming import conv
from sqlalchemy.sql.schema import DEFAULT_NAMING_CONVENTION

from loom.core.config import ConfigError
from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.core.model.audited import AuditedTable, AuditedTables
from loom.core.model.enums import OnDelete, StoreFill
from loom.core.model.field import Field
from loom.core.model.inference import AnnotatedClass, Annotation
from loom.core.model.introspection import (
    ColumnFieldInfo,
    ModelConstraints,
    ModelDeclaration,
    ModelKeys,
    PartialIndex,
    RowScope,
)
from loom.core.model.privilege import READ_WRITE, Privilege
from loom.core.model.projection import Projection
from loom.core.model.relation import Relation
from loom.core.model.scoped import ScopeColumn, ScopedTable, ScopedTables
from loom.core.model.types import JSON as JSON_COLUMN
from loom.core.model.types import ColumnKind, ColumnType
from loom.core.projection.loaders import (
    ProjectionDescriptor,
    is_projection_descriptor,
)
from loom.core.projection.plan import ProjectionPlan, ProjectionStep
from loom.core.schema_names import MAX_IDENTIFIER_LENGTH, naming_convention
from loom.core.stores.catalog import StoreKey, StoreModels
from loom.core.stores.encryption import FieldCipher
from loom.stores.sqlalchemy.core_model import CoreModel, CoreProfilePlan, CoreRelationStep
from loom.stores.sqlalchemy.encrypted import CIPHER_KEY, EncryptedText
from loom.stores.sqlalchemy.loaders import SqlProjection
from loom.stores.sqlalchemy.relations import (
    ForeignKeyReference,
    RelationMapping,
    RelationResolver,
)
from loom.stores.sqlalchemy.scoped_ddl import SCHEMA_KEY, GuardTable
from loom.stores.sqlalchemy.values import COLUMN_TYPE_INFO

_SA_TYPE_MAP: dict[ColumnKind, Callable[..., Any]] = {
    ColumnKind.STRING: String,
    ColumnKind.TEXT: Text,
    ColumnKind.TINY_INTEGER: SmallInteger,
    ColumnKind.SMALL_INTEGER: SmallInteger,
    ColumnKind.INTEGER: Integer,
    ColumnKind.BIG_INTEGER: lambda: BigInteger().with_variant(Integer(), "sqlite"),
    ColumnKind.FLOAT: Float,
    ColumnKind.REAL: REAL,
    ColumnKind.BOOLEAN: Boolean,
    ColumnKind.NUMERIC: Numeric,
    ColumnKind.JSON: JSON,
    ColumnKind.BYTES: LargeBinary,
    ColumnKind.DATE: Date,
    ColumnKind.TIME: Time,
    ColumnKind.DATETIME: DateTime,
    ColumnKind.UUID: Uuid,
    ColumnKind.POSTGRES_JSONB: PG_JSONB,
    ColumnKind.POSTGRES_UUID: PG_UUID,
    ColumnKind.POSTGRES_TSVECTOR: PG_TSVECTOR,
    ColumnKind.POSTGRES_INET: PG_INET,
    ColumnKind.POSTGRES_ARRAY: PG_ARRAY,
}


SQL_FILL_EXPRESSIONS = {
    StoreFill.NOW: func.now,
}


@dataclass(slots=True, eq=False)
class SqlCompilation:
    """Own the compiled mappings and read plans for one SQLAlchemy metadata."""

    metadata: MetaData
    compiled: dict[type[msgspec.Struct], Any] = field(default_factory=dict)
    model_tables: dict[type, Table] = field(default_factory=dict)
    models: dict[str, type[msgspec.Struct]] = field(default_factory=dict)
    core: dict[type, CoreModel] = field(default_factory=dict)
    scoped: ScopedTables = field(default_factory=ScopedTables)
    audited: dict[tuple[str | None, str], AuditedTable] = field(default_factory=dict)
    registries: list[sa_registry] = field(default_factory=list)
    _compiling: bool = field(default=False, init=False)

    @classmethod
    def for_metadata(cls, metadata: MetaData) -> SqlCompilation:
        """Return the compilation attached to metadata, attaching a new one on first use."""
        info = metadata.info
        if (existing := info.get(_COMPILATION_KEY)) is not None:
            return cast(SqlCompilation, existing)
        return cast(SqlCompilation, info.setdefault(_COMPILATION_KEY, cls(metadata)))

    @contextmanager
    def _batch(self) -> Generator[SqlCompilation, None, None]:
        candidate: SqlCompilation = replace(
            self,
            compiled=self.compiled.copy(),
            model_tables=self.model_tables.copy(),
            models=self.models.copy(),
            core=self.core.copy(),
            audited=self.audited.copy(),
            registries=[],
        )
        table_names = set(self.metadata.tables)
        self._compiling = True
        try:
            yield candidate
        except BaseException:
            try:
                candidate.dispose()
            finally:
                for name in self.metadata.tables.keys() - table_names:
                    self.metadata.remove(self.metadata.tables[name])
            raise
        else:
            self._publish(candidate)
        finally:
            self._compiling = False

    def _publish(self, candidate: SqlCompilation) -> None:
        self.compiled = candidate.compiled
        self.model_tables = candidate.model_tables
        self.models = candidate.models
        self.core = candidate.core
        self.scoped = candidate.scoped
        self.audited = candidate.audited
        self.registries.extend(candidate.registries)

    def dispose(self) -> None:
        for registry in reversed(self.registries):
            registry.dispose()

    def _require_idle(self) -> None:
        if self._compiling:
            raise InvalidUse("A compilation is already in progress for this metadata")

    def reset(self, naming_convention: Mapping[str, str] | None | _Keep) -> None:
        self._require_idle()
        self.dispose()
        self.metadata.clear()
        self.compiled.clear()
        self.model_tables.clear()
        self.models.clear()
        self.core.clear()
        self.scoped = ScopedTables()
        self.audited.clear()
        self.registries.clear()
        if naming_convention is not _KEEP_CONVENTION:
            self.metadata.naming_convention = (
                dict(naming_convention) if naming_convention else DEFAULT_NAMING_CONVENTION
            )

    def compile_model(self, struct_cls: type[msgspec.Struct]) -> Any:
        """Map a Loom model's columns as a SQLAlchemy declarative class.

        Use :meth:`compile_all` to compile relationships. When it adds relationships
        for this model, :meth:`sa_model` returns the new mapping of the same table.
        """
        self._require_idle()
        if struct_cls not in self.compiled:
            with self._batch() as candidate:
                candidate._register_table(struct_cls, {})
                candidate._map_models({struct_cls: {}})
        return self.compiled[struct_cls]

    def _register_table(
        self, struct_cls: type[msgspec.Struct], models_by_table: Mapping[str, type]
    ) -> None:
        if struct_cls in self.model_tables:
            return

        declaration = ModelDeclaration(struct_cls)
        table_name = declaration.table_name
        if "." in table_name:
            raise InvalidValue(
                f"{struct_cls.__name__}: __tablename__ {table_name!r} is dotted, which names a "
                "lake table and not a SQL table; use a simple __tablename__ and route the "
                "lake table with an entry in storage.tables"
            )
        column_fields = declaration.column_fields
        self._refuse_undeclared_column_types(struct_cls, column_fields)
        self._refuse_nested_plaintext(struct_cls, column_fields)
        scopes = RowScope(struct_cls).columns()
        boundary = next((scope for scope in scopes if scope.is_boundary), None)
        constraints, composite_columns = self._foreign_key_constraints(
            struct_cls, column_fields, boundary, models_by_table
        )
        constraints += self._declared_constraints(struct_cls, table_name)
        partition = ModelConstraints(struct_cls).partition()
        update_fills = declaration.update_fills(struct_cls)
        columns = [
            self._column(table_name, name, info, composite_columns, update_fills.get(name))
            for name, info in column_fields.items()
        ]
        options: dict[str, Any] = (
            {"postgresql_partition_by": f"RANGE ({partition.column})"}
            if partition is not None
            else {}
        )
        table = Table(table_name, self.metadata, *columns, *constraints, **options)
        self._check_declared_name_lengths(struct_cls, constraints)
        self._check_distinct_names(struct_cls, table)
        self.model_tables[struct_cls] = table
        self.models[table.fullname] = struct_cls
        self._register_protection(struct_cls, table, scopes, partition)

    def compile_all(self, *classes: type[msgspec.Struct], store: StoreKey | None = None) -> None:
        """Compile a batch of models, relationships and Core plans in one metadata.

        Discover same-store dependencies from relation annotations and projection
        loaders. Pass many-to-many association models explicitly. A direct relation
        without a model annotation needs a foreign key of the form ``table.column``.

        Store preparation supplies its catalog key and uses catalog ownership,
        including the default store for unassigned models. Direct calls without a
        key check ownership only between models with explicit store assignments.
        Build tables and validate relation and projection plans before mapping a
        batch. A failed batch leaves the previous compilation in place.
        """
        self._require_idle()
        with self._batch() as candidate:
            dependencies = candidate._compile_dependencies(classes)
            staged = self._staged_models()
            models = dict.fromkeys(dependencies) | staged
            staged_projections = {cls: candidate._projection_dependencies(cls) for cls in staged}
            if store is not None:
                targets = dict.fromkeys(
                    target for links in staged_projections.values() for target in links.values()
                )
                StoreModels(store, tuple(models | targets)).require_membership()
            for cls in models:
                links = dependencies.get(cls, staged_projections.get(cls, {}))
                for name, target in links.items():
                    candidate.require_same_store(cls, target, name)
            ordered = self._compile_order(
                list(dependencies),
                {cls: frozenset(links.values()) for cls, links in dependencies.items()},
            )
            models_by_table = {
                candidate.table_fullname(ModelDeclaration(cls).table_name): cls for cls in ordered
            }
            for cls in ordered:
                candidate._register_table(cls, models_by_table)

            planned = candidate._plan_models(models)
            steps = {cls: planned[cls] for cls in staged | dict.fromkeys(ordered)}
            mappings = {
                cls: relations
                for cls, relations in steps.items()
                if cls not in self.compiled or (cls in staged and relations)
            }
            for cls, relations in steps.items():
                if cls in dependencies or cls in mappings:
                    candidate._compile_core_model(cls, relations)
            candidate._map_models(mappings)

    def sa_model(self, struct_cls: type) -> type | None:
        """The SQLAlchemy class compiled for *struct_cls*, or ``None`` before it is compiled."""
        return self.compiled.get(struct_cls)

    def core_model(self, struct_cls: type) -> CoreModel | None:
        """The :class:`CoreModel` of *struct_cls*, or ``None`` before :meth:`compile_all`."""
        return self.core.get(struct_cls)

    @staticmethod
    def _compile_order(
        models: list[type[msgspec.Struct]],
        deps: dict[type[msgspec.Struct], frozenset[type[msgspec.Struct]]],
    ) -> list[type[msgspec.Struct]]:
        """Kahn's algorithm: return *models* with dependency leaves first.

        Ties are released in the input order of *models*.  If a cycle is detected
        (remaining nodes after BFS exhaustion), the cyclic models are appended in
        their input order.  Circular references are valid because
        ``compile_model`` is idempotent and relationships are resolved after all
        models are registered.
        """
        model_set = set(models)
        in_degree: dict[type[msgspec.Struct], int] = dict.fromkeys(models, 0)
        dependents: dict[type[msgspec.Struct], list[type[msgspec.Struct]]] = {m: [] for m in models}
        for m in models:
            for dep in deps.get(m, frozenset()):
                if dep in model_set:
                    in_degree[m] += 1
                    dependents[dep].append(m)

        queue: deque[type[msgspec.Struct]] = deque(m for m in models if in_degree[m] == 0)
        result: list[type[msgspec.Struct]] = []
        while queue:
            node = queue.popleft()
            result.append(node)
            for dependent in dependents[node]:
                in_degree[dependent] -= 1
                if in_degree[dependent] == 0:
                    queue.append(dependent)
        processed = set(result)
        result.extend(m for m in models if m not in processed)
        return result

    def _staged_models(self) -> dict[type[msgspec.Struct], None]:
        """Columns-only mappings awaiting a Core plan, in publication order."""
        return {cls: None for cls in self.compiled if cls not in self.core}

    def _plan_models(
        self, models: dict[type[msgspec.Struct], None]
    ) -> dict[type[msgspec.Struct], dict[str, CoreRelationStep]]:
        steps: dict[type[msgspec.Struct], dict[str, CoreRelationStep]] = {}
        for cls in models:
            hints = AnnotatedClass(cls).type_hints()
            steps[cls] = {
                name: RelationResolver(self, cls, name, rel, hints.get(name)).step()
                for name, rel in ModelDeclaration(cls).relations.items()
            }
        return steps

    def _map_models(self, steps: dict[type[msgspec.Struct], dict[str, CoreRelationStep]]) -> None:
        if not steps:
            return
        registry = sa_registry(metadata=self.metadata)
        self.registries.append(registry)
        base = registry.generate_base()
        for cls in steps:
            table = self.model_tables[cls]
            mapped = type(
                cls.__name__ + "SA",
                (base,),
                {"__table__": table, "__tablename__": table.name, "__struct_cls__": cls},
            )
            self.compiled[cls] = mapped
        for cls, relations in steps.items():
            self._attach_relations(cls, relations)
        registry.configure(cascade=True)

    def _compile_dependencies(
        self, roots: tuple[type[msgspec.Struct], ...]
    ) -> dict[type[msgspec.Struct], dict[str, type[msgspec.Struct]]]:
        """Find named relation and projection edges in discovery order."""
        all_deps: dict[type[msgspec.Struct], dict[str, type[msgspec.Struct]]] = {}
        queue: deque[type[msgspec.Struct]] = deque(roots)

        while queue:
            cls = queue.popleft()
            if cls in all_deps:
                continue
            direct = self._collect_direct_deps(cls)
            all_deps[cls] = direct
            queue.extend(dep for dep in frozenset(direct.values()) if dep not in all_deps)

        return all_deps

    def _collect_direct_deps(self, struct_cls: type) -> dict[str, type[msgspec.Struct]]:
        hints = AnnotatedClass(struct_cls).type_hints()
        declaration = ModelDeclaration(struct_cls)
        dependencies = {
            name: persisted
            for name in declaration.relations
            if (model := Annotation(hints.get(name)).model_type()) is not None
            and (persisted := ModelDeclaration(model).persistible_model) is not None
        }
        return dependencies | self._projection_dependencies(struct_cls)

    def _projection_dependencies(self, owner: type) -> dict[str, type[msgspec.Struct]]:
        return {
            name: persisted
            for name, projection in ModelDeclaration(owner).projections.items()
            if (target := self._resolve_loader_model(projection.loader)) is not None
            and (persisted := ModelDeclaration(target).persistible_model) is not None
        }

    def require_same_store(self, owner: type, target: type, name: str) -> None:
        """Refuse a resolved dependency between models declaring different stores."""
        if not (ModelDeclaration(owner).declares_store and ModelDeclaration(target).declares_store):
            return
        owner_store = ModelDeclaration(owner).store
        target_store = ModelDeclaration(target).store
        if target_store != owner_store:
            raise InvalidType(
                f"{owner.__name__}.{name} targets {target.__name__} in store "
                f"{target_store!r}, but the owner is in store {owner_store!r}"
            )

    def table_fullname(self, table: str) -> str:
        """Apply this compilation's schema to an unqualified table name."""
        schema = self.metadata.schema
        return f"{schema}.{table}" if schema and table and "." not in table else table

    def foreign_key_reference(self, foreign_key: str) -> ForeignKeyReference:
        """Split a foreign key into its schema-aware table and column names."""
        table, _, column = foreign_key.rpartition(".")
        return ForeignKeyReference(self.table_fullname(table), column)

    def _attach_relations(
        self, struct_cls: type[msgspec.Struct], steps: dict[str, CoreRelationStep]
    ) -> None:
        mapper = self.compiled[struct_cls].__mapper__
        relations = ModelDeclaration(struct_cls).relations
        for name, step in steps.items():
            mapping = RelationMapping(step, relations[name])
            mapper.add_property(name, mapping.relationship_for(self.compiled[step.related_struct]))

    def _foreign_key_constraints(
        self,
        struct_cls: type,
        fields: dict[str, ColumnFieldInfo],
        boundary: ScopeColumn | None,
        models_by_table: Mapping[str, type],
    ) -> tuple[list[Constraint | Index], set[str]]:
        constraints: list[Constraint | Index] = []
        composite: set[str] = set()
        for name, info in fields.items():
            if info.field.foreign_key is None:
                continue
            constraint = self._constraint_for_field(
                struct_cls, name, info.field, boundary, models_by_table
            )
            if constraint is not None:
                constraints.append(constraint)
                composite.add(name)
        return constraints, composite

    def _constraint_for_field(
        self,
        struct_cls: type,
        name: str,
        field: Field,
        boundary: ScopeColumn | None,
        models_by_table: Mapping[str, type],
    ) -> ForeignKeyConstraint | None:
        reference = self.foreign_key_reference(field.foreign_key or "")
        target = models_by_table.get(reference.table) or self.models.get(reference.table)
        if target is None:
            if boundary is not None:
                raise InvalidValue(
                    f"{ModelDeclaration(struct_cls).table_name}.{name} references "
                    f"{reference.table}, which is not compiled with it; "
                    "compile both models together so C6, C7 and C9 apply"
                )
            return None
        target_boundary = next((s for s in RowScope(target).columns() if s.is_boundary), None)
        if boundary is None:
            if target_boundary is not None:
                raise InvalidValue(
                    f"C7: {struct_cls.__name__} is unscoped and cannot reference scoped "
                    f"{reference.table}"
                )
            return None
        if target_boundary is None:
            self._check_c9(struct_cls, field.on_delete, target)
            return None
        return self._composite_fk(
            struct_cls, name, field, boundary, target, target_boundary, reference.column
        )

    def _compile_core_model(
        self, struct_cls: type[msgspec.Struct], relation_steps: dict[str, CoreRelationStep]
    ) -> None:
        table = self.model_tables[struct_cls]
        declaration = ModelDeclaration(struct_cls)
        column_fields = declaration.column_fields
        columns = tuple(table.c[name] for name in column_fields if name in table.c)
        profiles = _ProfileCompilation(struct_cls, columns, relation_steps).plans()

        core_model = CoreModel(struct_cls, table, declaration.id_attribute, profiles)
        for name, col in zip(column_fields, columns, strict=False):
            setattr(core_model, name, col)

        self.core[struct_cls] = core_model

    def _column(
        self,
        table_name: str,
        name: str,
        info: ColumnFieldInfo,
        composite_columns: set[str],
        update_fill: StoreFill | None,
    ) -> Column[Any]:
        column = info.field
        col_type = self._sa_type_of(
            cast(ColumnType, info.column_type),
            table=table_name,
            column=name,
            cipher=self.metadata.info.get(CIPHER_KEY),
        )
        if isinstance(col_type, JSON):
            col_type = type(col_type)(none_as_null=True)
        kwargs: dict[str, Any] = {
            "nullable": column.nullable,
            "info": {COLUMN_TYPE_INFO: info.column_type},
        }
        if column.primary_key:
            kwargs["primary_key"] = True
            kwargs["autoincrement"] = column.fill_on_create is StoreFill.GENERATED_ID
        if column.unique:
            kwargs["unique"] = True
        if column.index:
            kwargs["index"] = True
        fill = column.fill_on_create
        if fill is not None and (factory := SQL_FILL_EXPRESSIONS.get(fill)) is not None:
            kwargs["server_default"] = factory()
        if update_fill is not None:
            expression = SQL_FILL_EXPRESSIONS[update_fill]()
            kwargs["onupdate"] = expression
            kwargs["server_onupdate"] = expression
        if column.foreign_key is None or name in composite_columns:
            return Column(name, col_type, **kwargs)
        on_delete = None if column.on_delete is None else column.on_delete.value
        return Column(name, col_type, ForeignKey(column.foreign_key, ondelete=on_delete), **kwargs)

    def _register_protection(
        self, struct_cls: type, table: Table, scopes: tuple[ScopeColumn, ...], partition: Any
    ) -> None:
        """Record the scope and audit declarations for a table."""
        scoped = None
        if scopes:
            scoped = ScopedTable(
                schema=table.schema,
                name=table.name,
                scopes=scopes,
                privileges=frozenset(getattr(struct_cls, "__scope_privileges__", READ_WRITE)),
                partition_by=None if partition is None else partition.column,
            )
            self.scoped = self.scoped.with_table(scoped)
        declaration = ModelDeclaration(struct_cls)
        if declaration.is_audited:
            try:
                audited = AuditedTable.from_model(
                    struct_cls,
                    schema=table.schema,
                    name=table.name,
                    columns=(column.name for column in table.columns),
                    key_columns=(column.name for column in table.primary_key.columns),
                )
            except ValueError as exc:
                raise ConfigError(str(exc)) from exc
            self.audited[(table.schema, table.name)] = audited
        if (schema := self.metadata.info.get(SCHEMA_KEY)) is not None:
            GuardTable.listen(
                table, schema=schema, scoped=scoped, privileges=declaration.privileges
            )

    @classmethod
    def sa_table_for(cls, struct_cls: type, name: str) -> Table:
        """Return a Core ``Table`` named *name* whose columns are those of *struct_cls*.

        Each column has the type :func:`compile_model` gives the field; keys,
        constraints and defaults are left out, and so is nullability: every column
        is nullable, since the table is built for inserts and no DDL is issued
        from it. Each call creates fresh metadata for the table without
        registering a model mapping.

        Raises:
            InvalidValue: If a field is undeclared: a ``Decimal``, plain enum,
                ``Literal`` or other type with no inferred column and no declared one.
        """
        column_fields = ModelDeclaration(struct_cls).column_fields
        cls._refuse_undeclared_column_types(struct_cls, column_fields)
        columns = [
            Column(
                field_name,
                cls._sa_type_of(
                    cast(ColumnType, info.column_type),
                    table=name,
                    column=field_name,
                    cipher=None,
                ),
                info={COLUMN_TYPE_INFO: info.column_type},
            )
            for field_name, info in column_fields.items()
        ]
        return Table(name, MetaData(), *columns)

    @staticmethod
    def _refuse_undeclared_column_types(
        struct_cls: type, column_fields: Mapping[str, ColumnFieldInfo]
    ) -> None:
        """Refuse a field whose column type is neither declared nor inferred.

        Raises:
            InvalidValue: Naming the model, the field, why no type is inferred and
                how to declare one.
        """
        for name, info in column_fields.items():
            if info.resolved.is_undeclared:
                raise InvalidValue(
                    f"{struct_cls.__name__}.{name}: no column type is inferred from "
                    f"{info.resolved.reason}; declare it, e.g. "
                    "`Annotated[Decimal, Numeric(precision=12, scale=2)]` for a Decimal, "
                    "`ColumnField(String(20))` for an Enum or Literal, "
                    "`ColumnField(JSON)` to store it as JSON, "
                    "or store a str, int or Decimal and convert it in the domain"
                )

    @staticmethod
    def _refuse_nested_plaintext(
        struct_cls: type, column_fields: Mapping[str, ColumnFieldInfo]
    ) -> None:
        """Refuse a JSON column whose type reaches an encrypted column.

        Raises:
            InvalidValue: Naming the model, the field and the nested encrypted field.
        """
        for name, info in column_fields.items():
            if cast(ColumnType, info.column_type).portable() != JSON_COLUMN:
                continue
            if reached := ModelDeclaration.encrypted_reach(info.source.annotation):
                held, column = reached
                raise InvalidValue(
                    f"{struct_cls.__name__}.{name}: a JSON column would store the encrypted "
                    f"field {held.__name__}.{column} in plain text"
                )

    @staticmethod
    def _sa_type_of(
        col_type: ColumnType, *, table: str, column: str, cipher: FieldCipher | None
    ) -> Any:
        """The SQLAlchemy type of the column *column* of *table*."""
        if col_type.kind is ColumnKind.ENCRYPTED_TEXT:
            return EncryptedText(table=table, column=column, cipher=cipher)
        return SqlCompilation._build_sa_column_type(col_type)

    @staticmethod
    def _build_sa_column_type(col_type: ColumnType) -> Any:
        sa_type_cls = _SA_TYPE_MAP.get(col_type.kind)
        if sa_type_cls is None:
            raise InvalidValue(f"Unsupported column type: {col_type.kind}")
        args = tuple(
            SqlCompilation._build_sa_column_type(arg) if isinstance(arg, ColumnType) else arg
            for arg in col_type.args
        )
        return sa_type_cls(*args, **dict(col_type.kwargs))

    def _declared_constraints(self, struct_cls: type, table_name: str) -> list[Constraint | Index]:
        """Keys, indexes and checks declared on the model, in declaration order.

        ``__unique__`` constraints are unnamed, so the metadata's naming convention
        names them. ``__checks__`` are named by their rule, which a ``ck``
        convention may use as ``%(constraint_name)s``. Indexes carry a name loom
        builds; :class:`~sqlalchemy.sql.naming.conv` marks it final so no convention
        renames it, and :meth:`_check_declared_name_lengths` refuses one over
        Postgres's limit.

        Alembic's autogenerate does not compare CHECK constraints and does not
        compare the ``WHERE`` predicate of an index: adding, changing or removing a
        check on an existing table, and changing a predicate, are written by hand in
        a revision, and ``check`` does not report them as drift.
        """
        ModelKeys.derived_key(struct_cls)
        constraints: list[Constraint | Index] = [
            UniqueConstraint(*columns) for columns in ModelConstraints(struct_cls).unique()
        ]
        constraints += [
            Index(
                conv(f"ix_{table_name}_{'_'.join(columns)}"),
                *columns,
                info={_RULE_KEY: ("__indexes__", ", ".join(columns))},
            )
            for columns in ModelConstraints(struct_cls).indexes()
        ]
        constraints += [
            self._partial_index_of(table_name, partial)
            for partial in (
                *ModelConstraints(struct_cls).partial_unique(),
                *ModelConstraints(struct_cls).partial_indexes(),
            )
        ]
        constraints += [
            _check_constraint(rule, expression)
            for rule, expression in ModelConstraints(struct_cls).checks().items()
        ]
        return constraints

    @staticmethod
    def _partial_index_of(table_name: str, partial: PartialIndex) -> Index:
        """The index of one ``__partial_unique__`` or ``__partial_indexes__`` rule.

        ``partial.where`` is a Postgres DDL fragment the product declared on its
        model; other dialects build the index without it. It must be a static
        literal with no runtime input; loom checks only that it is a non-empty
        string.
        """
        return Index(
            conv(partial.name_in(table_name)),
            *partial.columns,
            unique=partial.kind.is_unique,
            postgresql_where=text(partial.where),
            info={_RULE_KEY: (partial.kind, partial.rule)},
        )

    @staticmethod
    def _check_declared_name_lengths(
        struct_cls: type, constraints: list[Constraint | Index]
    ) -> None:
        """Refuse a declared check or index whose final name Postgres would truncate.

        SQLAlchemy would raise only when emitting DDL for a plain name, and would
        shorten a final (``conv``) name with a hash; both are refused here instead.
        """
        for constraint in constraints:
            declared = constraint.info.get(_RULE_KEY)
            if declared is None:
                continue
            name = str(constraint.name)
            if len(name.encode()) > MAX_IDENTIFIER_LENGTH:
                raise InvalidValue(
                    f"{struct_cls.__name__}: {_declaration(*declared)} is named {name!r}, "
                    f"longer than the {MAX_IDENTIFIER_LENGTH} bytes Postgres keeps; shorten it"
                )

    @staticmethod
    def _check_distinct_names(struct_cls: type, table: Table) -> None:
        """Refuse a table where two constraints or indexes resolve to the same name.

        Postgres would reject the second one at DDL time. When both come from a
        model declaration the message names the two; when a foreign key is one of
        them it recommends ``fk_%(table_name)s_%(column_0_N_name)s``, since every
        composite FK of a scoped table starts with the boundary column.
        """
        seen: dict[str, Constraint | Index] = {}
        items: list[Constraint | Index] = [*table.constraints, *table.indexes]
        for item in items:
            if item.name is None:
                continue
            name = str(item.name)
            first = seen.setdefault(name, item)
            if first is item:
                continue
            clash = (first, item)
            rules = [rule for side in clash if (rule := side.info.get(_RULE_KEY)) is not None]
            sides = ""
            if len(rules) == len(clash):
                declarations = sorted(_declaration(attr, label) for attr, label in rules)
                sides = f", from {' and '.join(declarations)}"
            hint = ""
            if any(isinstance(side, ForeignKeyConstraint) for side in clash):
                hint = ", for FKs with fk_%(table_name)s_%(column_0_N_name)s"
            raise InvalidValue(
                f"{struct_cls.__name__}: table {table.name} has two constraints or indexes named "
                f"{name!r}{sides}; name them apart{hint}"
            )

    @staticmethod
    def _check_c9(struct_cls: type, action: OnDelete | None, target: type) -> None:
        if action is not None and action not in (OnDelete.RESTRICT, OnDelete.NO_ACTION):
            raise InvalidValue(f"C9: {struct_cls.__name__} references a global table with {action}")
        for group, privileges in ModelDeclaration(target).privileges.items():
            if privileges & {Privilege.UPDATE, Privilege.DELETE}:
                raise InvalidValue(
                    f"C9: {struct_cls.__name__} references {target.__name__}, "
                    f"writable by group {group}"
                )

    def _composite_fk(
        self,
        struct_cls: type,
        column: str,
        column_field: Field,
        boundary: ScopeColumn,
        target: type,
        target_boundary: ScopeColumn,
        ref: str,
    ) -> ForeignKeyConstraint:
        action = column_field.on_delete
        if action in (OnDelete.SET_NULL, OnDelete.SET_DEFAULT):
            raise InvalidValue(f"C6: {struct_cls.__name__}.{column} cannot use {action}")
        if target_boundary.scope != boundary.scope:
            raise InvalidValue(
                f"C6: {struct_cls.__name__}.{column} references a table scoped by "
                f"{target_boundary.scope!r}, not {boundary.scope!r}"
            )
        self._check_c6_target_key(struct_cls, column, target, target_boundary.column, ref)
        target_table = ModelDeclaration(target).table_name
        return ForeignKeyConstraint(
            [boundary.column, column],
            [f"{target_table}.{target_boundary.column}", f"{target_table}.{ref}"],
            ondelete=action.value if action is not None else None,
        )

    @staticmethod
    def _check_c6_target_key(
        struct_cls: type, column: str, target: type, target_boundary: str, ref: str
    ) -> None:
        fields = ModelDeclaration(target).column_fields
        keys = [tuple(name for name, info in fields.items() if info.field.primary_key)]
        keys += list(ModelConstraints(target).unique())
        if not any({target_boundary, ref} == set(key) for key in keys):
            raise InvalidValue(
                f"C6: {struct_cls.__name__}.{column} needs a key on "
                f"({target_boundary}, {ref}) in {target.__name__}"
            )

    @staticmethod
    def _resolve_loader_model(loader: Any) -> type | None:
        """Extract the concrete model type from a public loader descriptor.

        Returns ``None`` for custom loaders: only a registered descriptor declares a
        ``model`` the compiler may follow.  Both direct references
        (``CountLoader(model=Note)``) and lambda-wrapped forward references
        (``CountLoader(model=lambda: Note)``) are accepted.
        """
        from loom.core.projection.loaders import resolve_model_reference

        if not is_projection_descriptor(loader):
            return None
        return resolve_model_reference(loader.model)


_COMPILATION_KEY = "loom.compilation"
_RULE_KEY = "loom.rule"


class _Keep(Enum):
    """The default of :func:`reset_registry`: leave the naming convention as it is."""

    CONVENTION = "keep"


_KEEP_CONVENTION: Final = _Keep.CONVENTION


_shared = SqlCompilation.for_metadata(MetaData())


def _compilation_for(metadata: MetaData | None) -> SqlCompilation:
    return _shared if metadata is None else SqlCompilation.for_metadata(metadata)


def scoped_tables(metadata: MetaData | None = None) -> ScopedTables:
    """Row-scoped tables compiled into ``metadata``, keyed by ``(schema, name)``."""
    return _compilation_for(metadata).scoped


def audited_tables(metadata: MetaData | None = None) -> AuditedTables:
    """Audited tables compiled into ``metadata``, keyed by ``(schema, name)``."""
    return dict(_compilation_for(metadata).audited)


def compile_model(struct_cls: type[msgspec.Struct], *, metadata: MetaData | None = None) -> Any:
    """Map a Loom model's columns as a SQLAlchemy declarative class.

    Use :func:`compile_all` to compile relationships. When it adds relationships
    for this model, :func:`get_compiled` returns the new mapping of the same table.
    """
    return _compilation_for(metadata).compile_model(struct_cls)


def _declaration(attr: str, label: str) -> str:
    """How messages name a declaration: ``__indexes__ (a, b)``, else ``<attr> rule 'x'``."""
    if attr == "__indexes__":
        return f"{attr} ({label})"
    return f"{attr} rule {label!r}"


def _check_constraint(rule: str, expression: str) -> CheckConstraint:
    """The CHECK constraint of one ``__checks__`` rule.

    ``expression`` is a DDL fragment the product declared on its model. It must
    be a static literal with no runtime input; loom checks only that it is a
    non-empty string.
    """
    return CheckConstraint(expression, name=rule, info={_RULE_KEY: ("__checks__", rule)})


def compile_all(
    *classes: type[msgspec.Struct], metadata: MetaData | None = None, store: StoreKey | None = None
) -> None:
    """Run :meth:`SqlCompilation.compile_all` on *metadata*, the shared one by default."""
    _compilation_for(metadata).compile_all(*classes, store=store)


def get_compiled(struct_cls: type, *, metadata: MetaData | None = None) -> type | None:
    """Look up the SA class *struct_cls* compiled into *metadata*, the shared one by default."""
    return _compilation_for(metadata).sa_model(struct_cls)


def get_compiled_core(struct_cls: type, *, metadata: MetaData | None = None) -> CoreModel | None:
    """Look up the compiled :class:`CoreModel` of a Struct model.

    Returns ``None`` if the model has not been compiled via :func:`compile_all`.

    Args:
        struct_cls: The ``BaseModel`` Struct class.
        metadata: The metadata it was compiled into; the shared one by default.

    Returns:
        :class:`CoreModel` instance with column expressions and read methods,
        or ``None``.
    """
    return _compilation_for(metadata).core_model(struct_cls)


def get_metadata() -> MetaData:
    """Return the shared metadata: what :func:`compile_all` fills without a ``metadata``.

    A composed store compiles into its own metadata instead, which its
    session manager carries (``SessionManager.metadata``).
    """
    return _shared.metadata


def configured_naming_convention(
    value: Mapping[str, str] | None, *, path: str
) -> dict[str, str] | None:
    """Validate a store's ``schema.naming_convention`` setting.

    Args:
        value: The setting as written.
        path: Dotted path of the store's section, which the message names.

    Raises:
        ConfigError: Naming the setting and the first unknown kind.
    """
    try:
        return naming_convention(value)
    except ValueError as exc:
        raise ConfigError(f"{path}.schema.naming_convention: {exc}") from exc


def reset_registry(
    *, naming_convention: Mapping[str, str] | None | _Keep = _KEEP_CONVENTION
) -> None:
    """Clear the shared registry and, when asked, set the shared metadata's naming convention.

    Only what :func:`compile_all` compiled without a ``metadata`` lives there:
    a composed store compiles into a metadata of its own, which this leaves
    alone. Without the argument the convention is left as it is; ``None``
    restores SQLAlchemy's default.
    """
    _shared.reset(naming_convention)


@dataclass(frozen=True, slots=True)
class _ProfileCompilation:
    """Compile the selected relations and projections for each SQL read profile."""

    struct_cls: type
    columns: tuple[Column[Any], ...]
    relation_steps: dict[str, CoreRelationStep]

    def plans(self) -> dict[str, CoreProfilePlan]:
        declaration = ModelDeclaration(self.struct_cls)
        relations = declaration.relations
        projections = declaration.projections
        profiles = {"default"}
        members: Iterator[Relation | Projection] = chain(relations.values(), projections.values())
        for member in members:
            profiles.update(member.profiles)

        plans = {}
        for profile in profiles:
            profile_steps = tuple(
                self.relation_steps[name]
                for name, rel in relations.items()
                if profile in rel.profiles
            )
            loaded_relations = frozenset(step.attr for step in profile_steps)
            projection_steps = {
                name: self._projection_step(name, projection, loaded_relations)
                for name, projection in projections.items()
                if profile in projection.profiles
            }
            plans[profile] = CoreProfilePlan(
                columns=self.columns,
                relation_steps=profile_steps,
                projection_plan=ProjectionPlan.from_steps(projection_steps),
                id_attr=declaration.id_attribute,
            )
        self._refuse_composite_key_loads(declaration.id_attributes, plans)
        return plans

    def _refuse_composite_key_loads(
        self, key: tuple[str, ...], plans: dict[str, CoreProfilePlan]
    ) -> None:
        if len(key) == 1:
            return

        relations = {step.attr for plan in plans.values() for step in plan.relation_steps}
        projections = {
            step.name
            for plan in plans.values()
            for level in plan.projection_plan.levels
            for step in level
            if not step.prefer_memory
        }
        loads = sorted(relations | projections)
        if loads:
            raise InvalidValue(
                f"{self.struct_cls.__name__} has the composite primary key ({', '.join(key)}); the "
                f"backend loads {', '.join(loads)} by its first key column only, so drop "
                "them from the model and load them by hand"
            )

    def _projection_step(
        self, name: str, projection: Projection, loaded_relations: frozenset[str]
    ) -> ProjectionStep:
        loader = projection.loader
        if is_projection_descriptor(loader):
            loader, prefer_memory = self._descriptor_loader(name, loader, loaded_relations)
        else:
            prefer_memory = callable(getattr_static(loader, "load_from_object", None))

        return ProjectionStep(
            name=name, projection=projection, prefer_memory=prefer_memory, loader=loader
        )

    def _descriptor_loader(
        self, name: str, loader: ProjectionDescriptor, loaded_relations: frozenset[str]
    ) -> tuple[Any, bool]:
        step = self._relation_for_loader(loader)
        if step is not None:
            if step.attr in loaded_relations:
                return loader.build_memory_loader(step.attr), True
            return SqlProjection(step).build_loader(loader), False

        relation = ModelDeclaration(self.struct_cls).relation_name_for(loader)
        if relation is None:
            raise InvalidValue(
                f"Projection '{name}': no relation found for "
                f"{type(loader).__name__}(model={loader.model.__name__}) "
                f"on {self.struct_cls.__name__}. "
                "Ensure the model has a relation typed with the target class."
            )
        return loader.build_memory_loader(relation), True

    def _relation_for_loader(self, loader: ProjectionDescriptor) -> CoreRelationStep | None:
        via = getattr(loader, "via", None)
        if via is not None:
            return self.relation_steps.get(via)
        model = loader.model
        return next(
            (step for step in self.relation_steps.values() if step.related_struct is model), None
        )
