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
        reference = self.foreign_key
        owner_pk = ModelDeclaration(self.owner).id_attribute
        fk_col, pk_col = reference.column, owner_pk
        secondary = target_fk = None
        if self.relation.cardinality is Cardinality.MANY_TO_MANY:
            target, secondary, target_fk, pk_col = self._through_secondary(model)
        else:
            target = self._direct_target(model)
            if self.relation.cardinality is Cardinality.MANY_TO_ONE:
                fk_col, pk_col = self._many_to_one_columns(target.__table__, reference.column)
        table: Table = target.__table__
        related_struct: type = target.__struct_cls__
        fields = ModelDeclaration(related_struct).column_fields
        return CoreRelationStep(
            attr=self.name,
            cardinality=self.relation.cardinality,
            target_table=table,
            target_cols=tuple(table.c[col] for col in fields if col in table.c),
            related_struct=related_struct,
            owner_pk_col=owner_pk,
            fk_col=fk_col,
            pk_col=pk_col,
            secondary_table=secondary,
            secondary_target_fk=target_fk,
        )

    @property
    def foreign_key(self) -> ForeignKeyReference:
        """The relation's foreign key, resolved in the compilation schema."""
        return ForeignKeyReference.parse(self.relation.foreign_key, self._schema)

    @property
    def annotated_model(self) -> type | None:
        """The model the relation's annotation names, if any."""
        return Annotation(self.hint).model_type()

    @property
    def _field(self) -> str:
        return f"{self.owner.__name__}.{self.name}"

    @property
    def _schema(self) -> str | None:
        return self.compilation.metadata.schema

    def _persistible_target(self) -> type | None:
        model = self.annotated_model
        if model is None:
            return None
        declaration = ModelDeclaration(model)
        if declaration.loom_model is not None and declaration.persistible_model is None:
            raise InvalidType(
                f"{self._field} targets {model.__name__}, which has no table of its own; "
                "point the relation at the model with the table"
            )
        return declaration.persistible_model

    def _direct_target(self, model: type | None) -> Any:
        if model is not None:
            return self._annotated_target(model)
        return self._foreign_key_target()

    def _annotated_target(self, model: type) -> Any:
        reference = self.foreign_key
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
        reference = self.foreign_key
        tables = self.compilation.tables
        if reference.qualified:
            target = tables.get(reference.table)
            candidates = []
            if target is not None and reference.column in target.__table__.c:
                candidates.append(reference.table)
        else:
            candidates = sorted(
                name for name, target in tables.items() if reference.column in target.__table__.c
            )
        return self._single_target(candidates)

    def _through_secondary(self, model: type | None) -> tuple[Any, Table | None, str, str]:
        name = self.relation.secondary
        secondary = (
            self.compilation.metadata.tables.get(
                ForeignKeyReference.table_fullname(name, self._schema)
            )
            if name
            else None
        )
        links = self._secondary_links(secondary, self.foreign_key.column)
        target = self._single_target(sorted(links), model)
        secondary_target_fk, pk_col = links[target.__table__.fullname]
        return target, secondary, secondary_target_fk, pk_col

    def _secondary_links(
        self, secondary: Table | None, owner_fk: str
    ) -> dict[str, tuple[str, str]]:
        if secondary is None or owner_fk not in secondary.c:
            return {}
        owner: Table = self.compilation.compiled[self.owner].__table__
        owner_refs = {
            ForeignKeyReference.parse(fk.target_fullname, self._schema).table
            for fk in secondary.c[owner_fk].foreign_keys
        }
        if owner.fullname not in owner_refs:
            return {}

        links = {}
        tables = self.compilation.tables
        for column in secondary.c:
            if column.key == owner_fk:
                continue
            for fk in column.foreign_keys:
                reference = ForeignKeyReference.parse(fk.target_fullname, self._schema)
                target = tables.get(reference.table)
                if target is not None and reference.column in target.__table__.c:
                    links[reference.table] = column.key, reference.column
        return links

    def _single_target(self, candidates: list[str], model: type | None = None) -> Any:
        reference = self.foreign_key
        tables = self.compilation.tables
        if len(candidates) != 1 or (
            model is not None and self.compilation.compiled.get(model) is not tables[candidates[0]]
        ):
            target = f"{model.__name__} via " if model is not None else ""
            name = self.relation.secondary
            secondary = f" through {name!r}" if name else ""
            guidance = "; write table.column" if not reference.qualified and not name else ""
            raise InvalidType(
                f"{self._field} cannot resolve {target}{self.relation.foreign_key!r}{secondary} "
                f"to one target table in this compilation; candidates: {candidates}{guidance}"
            )
        return tables[candidates[0]]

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
