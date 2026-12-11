"""A template interface is not served; its specialisations read their model through it."""

from __future__ import annotations

from typing import Annotated, Any, Generic, TypeVar

import pytest

from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model import BaseModel, ColumnField
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.unit.rest.doubles import GetUserUseCase, ReadScannedRoutes

_Model = TypeVar("_Model")
_Narrowed = TypeVar("_Narrowed")
_Stamp = TypeVar("_Stamp")
_PARCEL_CRUD = (
    ("POST", "/parcels/"),
    ("GET", "/parcels/{id}"),
    ("GET", "/parcels/"),
    ("PATCH", "/parcels/{id}"),
    ("DELETE", "/parcels/{id}"),
)
_UNKNOWN_MODEL = (
    "{interface} generates CRUD routes over Parcel, which discovery did not find. "
    "Add its package to app.packages so its repository is registered."
)


class Parcel(BaseModel):
    __tablename__ = "template_parcels"

    id: int = ColumnField(primary_key=True)


class CrudTemplate(RestInterface[_Model]):
    auto = True


class ListTemplate(CrudTemplate[_Narrowed]):
    include = ("list",)


class WrittenTemplate(RestInterface[_Model]):
    prefix = "/written"
    routes = (make(RestRoute, use_case=GetUserUseCase, method="GET", path="/"),)


class Parcels(CrudTemplate[Parcel]):
    prefix = "/parcels"


class ReturnedParcels(Parcels):
    prefix = "/returned-parcels"
    include = ("get",)


class ListedParcels(ListTemplate[Parcel]):
    prefix = "/listed-parcels"


class DirectParcels(RestInterface[Parcel]):
    prefix = "/direct-parcels"
    auto = True


class Health(RestInterface):
    prefix = "/health"
    routes = WrittenTemplate.routes


class UnnamedParcels(CrudTemplate):
    prefix = "/unnamed-parcels"
    public = ("list",)


class UnnamedDepots(Health, CrudTemplate):
    prefix = "/unnamed-depots"


class OpenTemplate(CrudTemplate[_Model], RestInterface):
    pass


class TwoTemplates(CrudTemplate[_Model], WrittenTemplate[_Stamp]):
    pass


class FirstNamedParcels(TwoTemplates[Parcel, str]):
    prefix = "/first-named-parcels"


class NarrowedParcels(ListTemplate[_Narrowed], RestInterface[Parcel]):
    prefix = "/narrowed-parcels"


class PlainParcels(CrudTemplate, RestInterface[Parcel]):
    prefix = "/plain-parcels"
    include = ("list",)


class LabelledParcels(Parcels, WrittenTemplate):
    prefix = "/labelled-parcels"


class AuditedParcels(Health, RestInterface[Parcel]):
    prefix = "/audited-parcels"


class Stamped(Generic[_Stamp]):
    pass


class DatedParcels(Stamped[_Stamp], CrudTemplate[Parcel]):
    prefix = "/dated-parcels"


class Dated(Stamped[int]):
    pass


class DatedReturns(Dated, Parcels):
    prefix = "/dated-returns"


class PairTemplate(RestInterface[_Model], Generic[_Stamp, _Model]):
    auto = True


class PairedParcels(PairTemplate[str, Parcel]):
    prefix = "/paired-parcels"


class AnnotatedParcels(RestInterface[Annotated[Parcel, []]]):
    prefix = "/annotated-parcels"


class AnnotatedReturns(AnnotatedParcels):
    prefix = "/annotated-returns"


class SkipsInitSubclass:
    def __init_subclass__(cls) -> None:
        return


class SkippedParcels(SkipsInitSubclass, RestInterface[Parcel]):
    prefix = "/skipped-parcels"
    auto = True
    is_template = False


class AutoWithoutModel(RestInterface):
    prefix = "/models"
    auto = True
    public = ("list",)


class TestTemplateInterfaces:
    @pytest.mark.parametrize(
        ("interface", "model", "is_template"),
        [
            (CrudTemplate, None, True),
            (Parcels, Parcel, False),
            (ReturnedParcels, Parcel, False),
            (ListTemplate, None, True),
            (ListedParcels, Parcel, False),
            (Health, None, False),
            (RestInterface, None, True),
            (UnnamedParcels, None, True),
            (AuditedParcels, Parcel, False),
            (DatedParcels, Parcel, False),
            (DatedReturns, Parcel, False),
            (PairedParcels, Parcel, False),
            (NarrowedParcels, Parcel, False),
            (FirstNamedParcels, Parcel, False),
            (AnnotatedReturns, None, False),
        ],
        ids=[
            "template",
            "specialised",
            "leaf",
            "template-of-template",
            "two-levels",
            "no-model",
            "the-base-class",
            "template-subclassed-without-a-model",
            "base-without-a-model-first",
            "generic-mixin-first",
            "specialised-mixin-first",
            "two-parameter-template",
            "model-named-after-a-template",
            "first-of-two-templates",
            "unhashable-argument",
        ],
    )
    def test_an_interface_reads_its_model_through_its_templates(
        self, interface: type[RestInterface[Any]], model: type[Any] | None, is_template: bool
    ) -> None:
        assert (interface.model, interface.is_template) == (model, is_template)

    @pytest.mark.parametrize(
        ("classes", "published"),
        [
            (
                (CrudTemplate, Parcels, ReturnedParcels, Parcel),
                (*_PARCEL_CRUD, ("GET", "/returned-parcels/{id}")),
            ),
            ((CrudTemplate, ListTemplate, ListedParcels, Parcel), (("GET", "/listed-parcels/"),)),
            ((WrittenTemplate, OpenTemplate, Health), (("GET", "/health/"),)),
            (
                (CrudTemplate, WrittenTemplate, LabelledParcels, Parcel),
                (("GET", "/labelled-parcels/"),),
            ),
            ((CrudTemplate, PlainParcels, Parcel), (("GET", "/plain-parcels/"),)),
        ],
        ids=[
            "specialised-and-leaf",
            "two-template-levels",
            "template-with-routes",
            "model-named-beside-a-bare-template",
            "model-named-after-a-bare-template",
        ],
    )
    def test_only_the_specialisations_of_a_template_are_served(
        self,
        scanned_routes: ReadScannedRoutes,
        classes: tuple[type, ...],
        published: tuple[tuple[str, str], ...],
    ) -> None:
        selection = scanned_routes(*classes).select_routes()

        assert selection.published_keys == published

    @pytest.mark.parametrize("interface", [DirectParcels, Parcels], ids=["direct", "specialised"])
    def test_generated_crud_over_a_model_discovery_did_not_find_is_refused(
        self, scanned_routes: ReadScannedRoutes, interface: type[RestInterface[Any]]
    ) -> None:
        with pytest.raises(InvalidUse) as error:
            scanned_routes(CrudTemplate, interface)

        assert str(error.value) == _UNKNOWN_MODEL.format(interface=interface.__name__)

    @pytest.mark.parametrize(
        ("classes", "message"),
        [
            (
                (SkippedParcels, Parcel),
                "SkippedParcels was defined without RestInterface.__init_subclass__ running: "
                "one of its bases overrides __init_subclass__ without calling "
                "super().__init_subclass__(**kwargs)",
            ),
            (
                (CrudTemplate, UnnamedDepots),
                "UnnamedDepots inherits from the template CrudTemplate without naming its "
                "model: write CrudTemplate[Model]",
            ),
        ],
        ids=["definition-skipped", "template-not-subscripted"],
    )
    def test_a_faulty_definition_is_refused(
        self, scanned_routes: ReadScannedRoutes, classes: tuple[type, ...], message: str
    ) -> None:
        with pytest.raises(InvalidUse) as error:
            scanned_routes(*classes)

        assert str(error.value) == message

    @pytest.mark.parametrize(
        ("interface", "message"),
        [
            (
                UnnamedParcels,
                "UnnamedParcels: public ('list',) names auto-CRUD operations, but no CRUD route "
                "is generated: the model is still a type variable; name it when subclassing the "
                "template (Template[Model]); set `public` on each written route instead",
            ),
            (
                AutoWithoutModel,
                "AutoWithoutModel: public ('list',) names auto-CRUD operations, but no CRUD "
                "route is generated: the interface names no model (RestInterface[Model]); "
                "set `public` on each written route instead",
            ),
        ],
        ids=["template-subclassed-without-a-model", "no-model"],
    )
    def test_an_interface_without_a_model_says_why_it_generates_no_crud(
        self, interface: type[RestInterface[Any]], message: str
    ) -> None:
        with pytest.raises(InvalidValue) as error:
            interface.declared_routes()

        assert str(error.value) == message
