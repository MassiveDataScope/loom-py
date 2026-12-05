from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy import and_, event, inspect
from sqlalchemy.orm import Session, foreign, relationship

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model.enums import Cardinality
from loom.core.model.inference import Annotation
from loom.core.model.introspection import ModelDeclaration
from loom.stores.sqlalchemy.core_model import CoreRelationStep

if TYPE_CHECKING:
    from sqlalchemy import Column, ColumnElement, Table
    from sqlalchemy.orm import Mapper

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
    secondary: Table | None = None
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
        return CoreRelationStep(
            attr=self.name,
            cardinality=self.relation.cardinality,
            target_table=table,
            target_cols=tuple(table.c[col] for col in fields if col in table.c),
            related_struct=join.target,
            owner_pk_col=ModelDeclaration(self.owner).id_attribute,
            join_columns=join.columns,
            secondary_table=join.secondary,
            secondary_join_columns=join.secondary_columns,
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
        secondary = self._secondary_table()
        owner_pairs = self._secondary_owner_pairs(secondary)
        target_fk, reference = self._secondary_target_reference(secondary, owner_pairs[0][0].key)
        target = self._compiled_secondary_target(secondary, reference)
        if model is not None and model is not target:
            raise InvalidType(
                f"{self._field} targets {model.__name__}, "
                f"but {secondary.fullname!r} links to {reference.table!r}"
            )
        return _RelationJoin(
            target,
            tuple((local, link) for link, local in owner_pairs),
            secondary,
            self._constraint_pairs(
                secondary.c[target_fk], self.compilation.model_tables[target], reference.column
            ),
        )

    def _secondary_target_reference(
        self, secondary: Table, owner_fk: str
    ) -> tuple[str, ForeignKeyReference]:
        model = self.compilation.models[secondary.fullname]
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

    def _secondary_table(self) -> Table:
        name = self.relation.secondary
        if not name:
            raise InvalidType(f"{self._field} must declare secondary for a many-to-many relation")
        fullname = ForeignKeyReference.table_fullname(name, self._schema)
        model = self.compilation.models.get(fullname)
        if model is None:
            raise InvalidType(
                f"{self._field} cannot find secondary {fullname!r}; pass the association model"
            )
        return self.compilation.model_tables[model]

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


_SCOPE_PAIRS = "loom_scope_pairs"


@dataclass(frozen=True, slots=True)
class RelationMapping:
    """Map a directed join and protect scope columns from relationship writes."""

    step: CoreRelationStep
    declaration: Relation
    scoped: ScopedTables

    def attach(self, mapper: Mapper[Any], target: type) -> None:
        """Map the resolved join and register scope validation where needed."""
        step = self.step
        scope_pairs = self._scope_pairs
        foreign_columns = set(step.foreign_key_columns)
        writable = foreign_columns.difference(scope_pairs)
        viewonly = not writable
        rel = self.declaration
        info: dict[str, Any] = {"profiles": rel.profiles, "depends_on": rel.depends_on}
        if scope_pairs and writable:
            info[_SCOPE_PAIRS] = tuple(scope_pairs.values())
        mapper.add_property(
            step.attr,
            relationship(
                target,
                lazy="noload",
                uselist=step.uselist,
                info=info,
                back_populates=rel.back_populates,
                primaryjoin=self._primary_join(writable or foreign_columns),
                secondary=step.secondary_table,
                secondaryjoin=self._secondary_join,
                foreign_keys=step.foreign_key_columns if step.secondary_table is not None else (),
                remote_side=self._remote_side,
                viewonly=viewonly,
            ),
        )
        if viewonly:
            attribute = getattr(mapper.class_, step.attr)
            event.listen(attribute, "append" if step.uselist else "set", self._validate_assignment)

    @property
    def _secondary_join(self) -> ColumnElement[bool] | None:
        if self.step.secondary_table is None:
            return None
        return and_(*(link == target for link, target in self.step.secondary_join_columns))

    @property
    def _scope_pairs(self) -> dict[Column[Any], tuple[Column[Any], Column[Any]]]:
        step = self.step
        if step.secondary_table is not None:
            return {}
        foreign_columns = step.foreign_key_columns
        table = foreign_columns[0].table
        scoped = self.scoped.get((table.schema, table.name))
        if scoped is None:
            return {}
        scope_names = {scope.column for scope in scoped.scopes}
        return {
            column: pair
            for column, pair in zip(foreign_columns, step.join_columns, strict=True)
            if column.key in scope_names
        }

    @property
    def _remote_side(self) -> tuple[Column[Any], ...]:
        step = self.step
        if (
            step.cardinality is Cardinality.MANY_TO_ONE
            and step.join_columns[0][0].table is step.target_table
        ):
            return tuple(remote for _, remote in step.join_columns)
        return ()

    def _primary_join(self, foreign_columns: set[Column[Any]]) -> ColumnElement[bool]:
        step = self.step
        if step.secondary_table is not None:
            return and_(*(owner == link for owner, link in step.join_columns))
        return and_(
            *(
                (foreign(owner) if owner in foreign_columns else owner)
                == (foreign(target) if target in foreign_columns else target)
                for owner, target in step.join_columns
            )
        )

    def _validate_assignment(self, owner: Any, target: Any, *event_args: Any) -> None:
        if target is not None:
            self._require_matching_scope(
                owner, target, self.step.attr, tuple(self._scope_pairs.values())
            )

    @staticmethod
    def validate_pending_scopes(session: Session, flush_context: Any, instances: Any) -> None:
        """Reject assigned relations that disagree with the foreign row's scope."""
        for owner in session.new.union(session.dirty):
            state = inspect(owner)
            for relationship_property in state.mapper.relationships:
                pairs = relationship_property.info.get(_SCOPE_PAIRS)
                if not pairs:
                    continue
                for target in state.attrs[relationship_property.key].history.added:
                    if target is not None:
                        RelationMapping._require_matching_scope(
                            owner, target, relationship_property.key, pairs
                        )

    @staticmethod
    def _require_matching_scope(
        owner: Any,
        target: Any,
        name: str,
        pairs: tuple[tuple[Column[Any], Column[Any]], ...],
    ) -> None:
        for local, remote in pairs:
            owner_scope = getattr(owner, local.key)
            target_scope = getattr(target, remote.key)
            if owner_scope != target_scope:
                raise InvalidValue(
                    f"{owner.__struct_cls__.__name__}.{name}: "
                    f"owner scope {owner_scope!r} differs from target scope {target_scope!r}"
                )


event.listen(Session, "before_flush", RelationMapping.validate_pending_scopes)
