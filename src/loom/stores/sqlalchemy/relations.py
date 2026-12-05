from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from itertools import chain
from typing import TYPE_CHECKING, Any

from sqlalchemy import and_, event, inspect
from sqlalchemy.orm import foreign, relationship
from sqlalchemy.orm.attributes import flag_dirty

from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.core.model.enums import Cardinality
from loom.core.model.inference import Annotation
from loom.core.model.introspection import ModelDeclaration
from loom.stores.sqlalchemy.core_model import CoreRelationStep

if TYPE_CHECKING:
    from collections.abc import Mapping

    from sqlalchemy import Column, ColumnElement, Connection, Table
    from sqlalchemy.orm import Mapper, RelationshipProperty

    from loom.core.model.relation import Relation
    from loom.core.model.scoped import ScopedTables
    from loom.stores.sqlalchemy.schema import _Compilation


@dataclass(frozen=True, slots=True)
class ForeignKeyReference:
    """A column reference with its table name resolved in the compilation schema."""

    table: str
    column: str

    @classmethod
    def parse(cls, foreign_key: str, schema: str | None) -> ForeignKeyReference:
        """Split the column from its optional table and apply the default schema."""
        table, _, column = foreign_key.rpartition(".")
        return cls(cls.table_fullname(table, schema), column)

    @staticmethod
    def table_fullname(table: str, schema: str | None) -> str:
        """Apply the default schema to an unqualified table name."""
        if schema and table and "." not in table:
            return f"{schema}.{table}"
        return table

    @property
    def qualified(self) -> bool:
        """Whether the reference names a table."""
        return bool(self.table)


@dataclass(frozen=True, slots=True)
class _RelationJoin:
    target: type
    columns: tuple[tuple[Column[Any], Column[Any]], ...]
    secondary_model: type | None = None
    secondary_columns: tuple[tuple[Column[Any], Column[Any]], ...] = ()


@dataclass(frozen=True, slots=True)
class RelationResolver:
    """Resolve one declared relation within one SQLAlchemy compilation."""

    compilation: _Compilation
    owner: type
    name: str
    relation: Relation
    hint: Any

    def step(self) -> CoreRelationStep:
        """Build the join shared by ORM mapping and Core reads."""
        model = self._persistible_target()
        join = (
            self._through_secondary(model)
            if self.relation.cardinality is Cardinality.MANY_TO_MANY
            else self._direct_join(model)
        )
        table = self.compilation.model_tables[join.target]
        fields = ModelDeclaration(join.target).column_fields
        association = join.secondary_model
        return CoreRelationStep(
            attr=self.name,
            cardinality=self.relation.cardinality,
            owner_table=self.compilation.model_tables[self.owner],
            target_table=table,
            target_cols=tuple(table.c[col] for col in fields if col in table.c),
            related_struct=join.target,
            owner_pk_col=ModelDeclaration(self.owner).id_attribute,
            join_columns=join.columns,
            secondary_table=self.compilation.model_tables[association] if association else None,
            secondary_join_columns=join.secondary_columns,
            secondary_model=association,
        )

    @property
    def _foreign_key(self) -> ForeignKeyReference:
        """The relation's foreign key, resolved in the compilation schema."""
        return ForeignKeyReference.parse(self.relation.foreign_key, self._schema)

    @property
    def _field(self) -> str:
        return f"{self.owner.__name__}.{self.name}"

    @property
    def _schema(self) -> str | None:
        return self.compilation.metadata.schema

    def _persistible_target(self) -> type | None:
        model = Annotation(self.hint).model_type()
        if model is None:
            return None
        declaration = ModelDeclaration(model)
        if declaration.loom_model is not None and declaration.persistible_model is None:
            raise InvalidType(
                f"{self._field} targets {model.__name__}, which has no table of its own; "
                "point the relation at the model with the table"
            )
        return declaration.persistible_model

    def _direct_join(self, model: type | None) -> _RelationJoin:
        target = self._annotated_target(model) if model is not None else self._foreign_key_target()
        table = self.compilation.model_tables[target]
        owner = self.compilation.model_tables[self.owner]
        column = self._foreign_key.column
        if self.relation.cardinality is Cardinality.MANY_TO_ONE:
            local, remote = self._many_to_one_columns(table)
            return _RelationJoin(target, self._constraint_pairs(owner.c[local], table, remote))
        foreign = table.c[column]
        pairs = self._constraint_pairs(foreign, owner)
        if not pairs:
            raise InvalidType(
                f"{self._field} needs {table.fullname}.{column} to reference {owner.fullname}"
            )
        return _RelationJoin(target, tuple((local, remote) for remote, local in pairs))

    def _constraint_pairs(
        self, foreign: Column[Any], target: Table, column: str | None = None
    ) -> tuple[tuple[Column[Any], Column[Any]], ...]:
        for fk in foreign.foreign_keys:
            reference = ForeignKeyReference.parse(fk.target_fullname, self._schema)
            if (
                fk.constraint is not None
                and reference.table == target.fullname
                and (column is None or reference.column == column)
            ):
                return ((foreign, fk.column),) + tuple(
                    (element.parent, element.column)
                    for element in fk.constraint.elements
                    if element is not fk
                )
        return ()

    def _annotated_target(self, model: type) -> type:
        reference = self._foreign_key
        table = self.compilation.model_tables.get(model)
        target = f"{self._field} targets {model.__name__}"
        if table is None:
            raise InvalidType(f"{target}, which is not compiled in this compilation")
        if reference.qualified and reference.table != table.fullname:
            raise InvalidType(
                f"{target} ({table.fullname}) but foreign key names {reference.table}"
            )
        if (
            self.relation.cardinality is not Cardinality.MANY_TO_ONE or reference.qualified
        ) and reference.column not in table.c:
            raise InvalidType(
                f"{target} ({table.fullname}), which has no column {reference.column!r}"
            )
        return model

    def _foreign_key_target(self) -> type:
        reference = self._foreign_key
        if not reference.qualified:
            raise InvalidType(
                f"{self._field} has unqualified foreign key {self.relation.foreign_key!r}; "
                "write table.column or type the relation"
            )
        target = self.compilation.models.get(reference.table)
        if target is None or reference.column not in self.compilation.model_tables[target].c:
            raise InvalidType(
                f"{self._field} cannot resolve {self.relation.foreign_key!r} "
                "to a column in this compilation"
            )
        return target

    def _through_secondary(self, model: type | None) -> _RelationJoin:
        association = self._secondary_model()
        secondary = self.compilation.model_tables[association]
        owner_pairs = self._secondary_owner_pairs(secondary)
        target_fk, reference = self._secondary_target_reference(
            association, secondary, owner_pairs[0][0].key
        )
        target = self._compiled_secondary_target(secondary, reference)
        if model is not None and model is not target:
            raise InvalidType(
                f"{self._field} targets {model.__name__}, "
                f"but {secondary.fullname!r} links to {reference.table!r}"
            )
        return _RelationJoin(
            target,
            tuple((local, link) for link, local in owner_pairs),
            association,
            self._constraint_pairs(
                secondary.c[target_fk], self.compilation.model_tables[target], reference.column
            ),
        )

    def _secondary_target_reference(
        self, model: type, secondary: Table, owner_fk: str
    ) -> tuple[str, ForeignKeyReference]:
        links = [
            (name, ForeignKeyReference.parse(foreign_key, self._schema))
            for name, info in ModelDeclaration(model).column_fields.items()
            if name != owner_fk and (foreign_key := info.field.foreign_key) is not None
        ]
        tables = {reference.table for _, reference in links}
        if len(tables) > 1:
            raise InvalidType(
                f"{self._field} has targets {sorted(tables)} through {secondary.fullname!r}; "
                "use an association table that links the owner to one target table"
            )
        if len(links) > 1:
            columns = sorted(name for name, _ in links)
            raise InvalidType(
                f"{self._field} has target columns {columns} on {secondary.fullname!r}; "
                "use an association table with one target foreign key"
            )
        if not links:
            raise InvalidType(
                f"{self._field} declares no target foreign key on {secondary.fullname!r}"
            )
        return links[0]

    def _compiled_secondary_target(self, secondary: Table, reference: ForeignKeyReference) -> type:
        target = self.compilation.models.get(reference.table)
        if target is None:
            raise InvalidType(
                f"{self._field} target table {reference.table!r} through {secondary.fullname!r} "
                "is not compiled; pass the target model"
            )
        table = self.compilation.model_tables[target]
        if reference.column not in table.c:
            raise InvalidType(
                f"{self._field} target table {reference.table!r} through {secondary.fullname!r} "
                f"has no column {reference.column!r}"
            )
        return target

    def _secondary_model(self) -> type:
        name = self.relation.secondary
        if not name:
            raise InvalidType(f"{self._field} must declare secondary for a many-to-many relation")
        fullname = ForeignKeyReference.table_fullname(name, self._schema)
        model = self.compilation.models.get(fullname)
        if model is None:
            raise InvalidType(
                f"{self._field} cannot find secondary {fullname!r}; pass the association model"
            )
        return model

    def _secondary_owner_pairs(
        self, secondary: Table
    ) -> tuple[tuple[Column[Any], Column[Any]], ...]:
        reference = self._foreign_key
        if reference.qualified and reference.table != secondary.fullname:
            raise InvalidType(
                f"{self._field} foreign key {self.relation.foreign_key!r} "
                f"must name a column on {secondary.fullname!r}"
            )
        owner = self.compilation.model_tables[self.owner]
        column = secondary.c.get(reference.column)
        pairs = self._constraint_pairs(column, owner) if column is not None else ()
        if not pairs:
            raise InvalidType(
                f"{self._field} needs {secondary.fullname}.{reference.column} "
                f"to reference {owner.fullname}"
            )
        return pairs

    def _many_to_one_columns(self, target: Table) -> tuple[str, str]:
        reference = self._foreign_key
        if not reference.qualified:
            return reference.column, self._owner_column_target(target, reference.column)
        fields = ModelDeclaration(self.owner).column_fields
        candidates = [
            name
            for name, info in fields.items()
            if (foreign_key := info.field.foreign_key) is not None
            and ForeignKeyReference.parse(foreign_key, self._schema) == reference
        ]
        if len(candidates) > 1:
            raise InvalidType(
                f"{self._field} has multiple columns declaring foreign key "
                f'{self.relation.foreign_key!r}: {sorted(candidates)}. use foreign_key="<column>"'
            )
        if not candidates:
            raise InvalidType(
                f"{self._field} has no column declaring foreign key {self.relation.foreign_key!r}"
            )
        return candidates[0], reference.column

    def _owner_column_target(self, target: Table, column: str) -> str:
        info = ModelDeclaration(self.owner).column_fields.get(column)
        if info is None:
            raise InvalidType(f"{self._field} has no owner column {column!r}")
        reference = ForeignKeyReference.parse(info.field.foreign_key or "", self._schema)
        if reference.table != target.fullname or reference.column not in target.c:
            raise InvalidType(
                f"{self._field} owner column {column!r} must declare a foreign key "
                f"to {target.fullname!r}"
            )
        return reference.column


@dataclass(frozen=True, slots=True)
class RelationMapping:
    """Map a directed join and protect its scoped foreign columns."""

    step: CoreRelationStep
    declaration: Relation
    scoped: ScopedTables

    def relationship_for(self, target: type) -> RelationshipProperty[Any]:
        """Build the ORM relation using the same joins as the Core reader."""
        step = self.step
        primaryjoin, viewonly = self._primary_join()
        rel = self.declaration
        return relationship(
            target,
            lazy="noload",
            uselist=step.uselist,
            info={"profiles": rel.profiles, "depends_on": rel.depends_on},
            back_populates=rel.back_populates,
            primaryjoin=primaryjoin,
            secondary=step.secondary_table,
            secondaryjoin=self._secondary_join(),
            remote_side=self._remote_side(),
            viewonly=viewonly,
        )

    def scope_pairs(self) -> tuple[tuple[Column[Any], Column[Any]], ...]:
        """Resolve the scope comparisons between the related model rows."""
        step = self.step
        scopes = self._scope_columns()
        if step.secondary_table is not None:
            targets = dict(step.secondary_join_columns)
            return tuple(
                (owner, targets[link])
                for owner, link in step.join_columns
                if link in scopes and link in targets
            )
        return tuple(
            pair
            for column, pair in zip(step.foreign_key_columns, step.join_columns, strict=True)
            if column in scopes
        )

    def _scope_columns(self) -> set[Column[Any]]:
        table = self.step.foreign_key_table
        scoped = self.scoped.get((table.schema, table.name))
        if scoped is None:
            return set()
        return {table.c[scope.column] for scope in scoped.scopes}

    def _secondary_join(self) -> ColumnElement[bool] | None:
        step = self.step
        if step.secondary_table is None:
            return None
        return and_(*(link == target for link, target in step.secondary_join_columns))

    def _remote_side(self) -> tuple[Column[Any], ...]:
        step = self.step
        if step.cardinality is Cardinality.MANY_TO_ONE:
            return tuple(remote for _, remote in step.join_columns)
        return ()

    def _primary_join(self) -> tuple[ColumnElement[bool], bool]:
        step = self.step
        scope_columns = self._scope_columns()
        if step.secondary_table is not None:
            join = and_(*(owner == link for owner, link in step.join_columns))
            return join, bool(scope_columns)
        foreign_columns = set(step.foreign_key_columns)
        writable = foreign_columns - scope_columns
        annotated = writable or foreign_columns
        join = and_(
            *(
                (foreign(owner) if owner in annotated else owner)
                == (foreign(target) if target in annotated else target)
                for owner, target in step.join_columns
            )
        )
        return join, not writable


@dataclass(frozen=True, slots=True)
class ModelRelations:
    """Attach the relationships and scope validation owned by one ORM mapper."""

    mapper: Mapper[Any]
    mappings: tuple[RelationMapping, ...]

    def attach(self, targets: Mapping[type, type]) -> None:
        """Map the relations and validate assigned scopes during mapper writes."""
        scoped = {}
        for mapping in self.mappings:
            step = mapping.step
            relation = mapping.relationship_for(targets[step.related_struct])
            self.mapper.add_property(step.attr, relation)
            pairs = mapping.scope_pairs()
            if pairs:
                scoped[step.attr] = pairs
            if relation.viewonly and (pairs or step.secondary_model is not None):
                self._listen_for_read_only_edits(step)
        if scoped:
            self._listen_for_writes(scoped)

    def _listen_for_read_only_edits(self, step: CoreRelationStep) -> None:
        """Refuse scoped association edits and track scope-only edits for flush."""
        attribute = getattr(self.mapper.class_, step.attr)
        association = step.secondary_model
        if association is None:
            event.listen(
                attribute, "append" if step.uselist else "set", lambda owner, *_: flag_dirty(owner)
            )
            return

        owner_name = self.mapper.class_.__struct_cls__.__name__
        message = (
            f"{owner_name}.{step.attr} is read-only. To edit it, "
            f"write {association.__name__} rows instead."
        )

        def refuse(*_: object) -> None:
            raise InvalidUse(message)

        for operation in ("append", "remove", "bulk_replace"):
            event.listen(attribute, operation, refuse)

    def _listen_for_writes(
        self, scoped: dict[str, tuple[tuple[Column[Any], Column[Any]], ...]]
    ) -> None:
        validate = partial(self._validate_scopes, scoped)
        event.listen(self.mapper, "before_insert", validate)
        event.listen(self.mapper, "before_update", validate)

    def _validate_scopes(
        self,
        scoped: dict[str, tuple[tuple[Column[Any], Column[Any]], ...]],
        mapper: Mapper[Any],
        connection: Connection,
        owner: Any,
    ) -> None:
        state = inspect(owner)
        for name, pairs in scoped.items():
            history = state.attrs[name].history
            for target in chain(history.added, history.unchanged):
                if target is not None:
                    self._require_matching_scope(owner, target, name, pairs)

    def _require_matching_scope(
        self, owner: Any, target: Any, name: str, pairs: tuple[tuple[Column[Any], Column[Any]], ...]
    ) -> None:
        for local, remote in pairs:
            owner_scope = getattr(owner, local.key)
            target_scope = getattr(target, remote.key)
            if owner_scope != target_scope:
                raise InvalidValue(
                    f"{self.mapper.class_.__struct_cls__.__name__}.{name}: "
                    f"owner scope {owner_scope!r} differs from target scope {target_scope!r}"
                )
