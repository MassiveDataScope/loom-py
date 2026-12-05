from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from loom.core.errors import InvalidType
from loom.core.model.enums import Cardinality
from loom.core.model.inference import Annotation
from loom.core.model.introspection import ModelDeclaration
from loom.stores.sqlalchemy.core_model import CoreRelationStep

if TYPE_CHECKING:
    from sqlalchemy import Table

    from loom.core.model.relation import Relation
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
    target: Any
    fk_col: str
    pk_col: str
    secondary: Table | None = None
    secondary_target_fk: str | None = None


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
        table: Table = join.target.__table__
        related_struct: type = join.target.__struct_cls__
        fields = ModelDeclaration(related_struct).column_fields
        return CoreRelationStep(
            attr=self.name,
            cardinality=self.relation.cardinality,
            target_table=table,
            target_cols=tuple(table.c[col] for col in fields if col in table.c),
            related_struct=related_struct,
            owner_pk_col=self._owner_pk,
            fk_col=join.fk_col,
            pk_col=join.pk_col,
            secondary_table=join.secondary,
            secondary_target_fk=join.secondary_target_fk,
        )

    @property
    def _foreign_key(self) -> ForeignKeyReference:
        """The relation's foreign key, resolved in the compilation schema."""
        return ForeignKeyReference.parse(self.relation.foreign_key, self._schema)

    @property
    def _owner_pk(self) -> str:
        return ModelDeclaration(self.owner).id_attribute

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
        column = self._foreign_key.column
        if self.relation.cardinality is Cardinality.MANY_TO_ONE:
            fk_col, pk_col = self._many_to_one_columns(target.__table__, column)
            return _RelationJoin(target, fk_col, pk_col)
        return _RelationJoin(target, column, self._owner_pk)

    def _annotated_target(self, model: type) -> Any:
        reference = self._foreign_key
        target_sa = self.compilation.compiled.get(model)
        target = f"{self._field} targets {model.__name__}"
        if target_sa is None:
            raise InvalidType(f"{target}, which is not compiled in this compilation")
        table: Table = target_sa.__table__
        if reference.qualified and reference.table != table.fullname:
            raise InvalidType(
                f"{target} ({table.fullname}) but foreign key names {reference.table}"
            )
        if reference.column not in table.c:
            raise InvalidType(
                f"{target} ({table.fullname}), which has no column {reference.column!r}"
            )
        return target_sa

    def _foreign_key_target(self) -> Any:
        reference = self._foreign_key
        if not reference.qualified:
            raise InvalidType(
                f"{self._field} has unqualified foreign key {self.relation.foreign_key!r}; "
                "write table.column or type the relation"
            )
        target = self.compilation.tables.get(reference.table)
        if target is None or reference.column not in target.__table__.c:
            raise InvalidType(
                f"{self._field} cannot resolve {self.relation.foreign_key!r} "
                "to a column in this compilation"
            )
        return target

    def _through_secondary(self, model: type | None) -> _RelationJoin:
        secondary = self._secondary_table()
        owner_fk = self._secondary_owner_column(secondary)
        links = self._secondary_links(secondary, owner_fk)
        if not links:
            raise InvalidType(f"{self._field} has no target through {secondary.fullname!r}")
        if len(links) > 1:
            raise InvalidType(
                f"{self._field} has targets {sorted(links)} through {secondary.fullname!r}; "
                "use an association table that links the owner to one target table"
            )
        target_table, (target_fk, pk_col) = next(iter(links.items()))
        target = self.compilation.tables[target_table]
        if model is not None and self.compilation.compiled.get(model) is not target:
            raise InvalidType(
                f"{self._field} targets {model.__name__}, "
                f"but {secondary.fullname!r} links to {target_table!r}"
            )
        return _RelationJoin(target, owner_fk, pk_col, secondary, target_fk)

    def _secondary_table(self) -> Table:
        name = self.relation.secondary
        if not name:
            raise InvalidType(f"{self._field} must declare secondary for a many-to-many relation")
        fullname = ForeignKeyReference.table_fullname(name, self._schema)
        secondary = self.compilation.metadata.tables.get(fullname)
        if secondary is None:
            raise InvalidType(
                f"{self._field} cannot find secondary {fullname!r}; pass the association model"
            )
        return secondary

    def _secondary_owner_column(self, secondary: Table) -> str:
        reference = self._foreign_key
        if reference.qualified and reference.table != secondary.fullname:
            raise InvalidType(
                f"{self._field} foreign key {self.relation.foreign_key!r} "
                f"must name a column on {secondary.fullname!r}"
            )
        owner: Table = self.compilation.compiled[self.owner].__table__
        column = secondary.c.get(reference.column)
        if column is None or not any(
            ForeignKeyReference.parse(fk.target_fullname, self._schema).table == owner.fullname
            for fk in column.foreign_keys
        ):
            raise InvalidType(
                f"{self._field} needs {secondary.fullname}.{reference.column} "
                f"to reference {owner.fullname}"
            )
        return reference.column

    def _secondary_links(self, secondary: Table, owner_fk: str) -> dict[str, tuple[str, str]]:
        links = {}
        foreign_keys = (fk for column in secondary.c for fk in column.foreign_keys)
        for fk in foreign_keys:
            if fk.parent.key == owner_fk:
                continue
            reference = ForeignKeyReference.parse(fk.target_fullname, self._schema)
            target = self.compilation.tables.get(reference.table)
            if target is not None and reference.column in target.__table__.c:
                links[reference.table] = fk.parent.key, reference.column
        return links

    def _many_to_one_columns(self, target: Table, target_col: str) -> tuple[str, str]:
        target_key = ForeignKeyReference(target.fullname, target_col)
        for name, info in ModelDeclaration(self.owner).column_fields.items():
            foreign_key = info.field.foreign_key
            if (
                foreign_key is not None
                and ForeignKeyReference.parse(foreign_key, self._schema) == target_key
            ):
                return name, target_col
        raise InvalidType(
            f"{self._field} has no column declaring foreign key {self.relation.foreign_key!r}"
        )
