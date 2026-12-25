from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition import Project, Recipe
from loom.core.config import ConfigError
from loom.core.discovery import AppComponents
from loom.core.discovery.scanner import PackageScanner
from loom.core.stores import SERVER_PROFILE
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from tests.helpers.package_writer import CompiledPackageInstaller, PackageWriter, ScannerFactory

_MODEL = (
    "from loom.core.model import BaseModel\n"
    "class {name}(BaseModel):\n"
    "    __tablename__ = '{table}'\n"
    "    id: int\n"
)


class TestPackageScan:
    @pytest.mark.parametrize(
        "files",
        [
            pytest.param({"models.py": _MODEL.format(name="Product", table="products")}, id="flat"),
            pytest.param(
                {
                    "nested/__init__.py": "",
                    "nested/deeper/__init__.py": "",
                    "nested/deeper/models.py": _MODEL.format(name="Product", table="products"),
                },
                id="nested",
            ),
        ],
    )
    def test_finds_a_model_at_any_depth(
        self, write_package: PackageWriter, files: dict[str, str], build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_scan", files)

        result = build_scanner("acme_scan").discover()

        assert [model.__name__ for model in result.models] == ["Product"]

    def test_finds_nothing_outside_the_listed_package(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_inside", {"models.py": _MODEL.format(name="Inside", table="inside")})
        write_package("acme_outside", {"models.py": _MODEL.format(name="Outside", table="outside")})

        result = build_scanner("acme_inside").discover()

        assert [model.__name__ for model in result.models] == ["Inside"]

    def test_skips_reexports_abstract_classes_and_inherited_table_names(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package(
            "acme_filters",
            {
                "__init__.py": "from .models import Product\n",
                "models.py": (
                    "from abc import abstractmethod\n"
                    "from loom.core.model import BaseModel\n"
                    "from loom.core.di.installer import Installer\n"
                    "class Product(BaseModel):\n"
                    "    __tablename__ = 'products'\n"
                    "    id: int\n"
                    "class Child(Product):\n"
                    "    pass\n"
                    "class AbstractInstaller(Installer):\n"
                    "    @abstractmethod\n"
                    "    def install(self, container): ...\n"
                    "class ConcreteInstaller(AbstractInstaller):\n"
                    "    def install(self, container): pass\n"
                ),
            },
        )

        result = build_scanner("acme_filters").discover()

        assert [model.__name__ for model in result.models] == ["Product"]
        assert [installer.__name__ for installer in result.installers] == ["ConcreteInstaller"]

    def test_an_alias_repeats_the_class_in_classes_only(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        models = [_MODEL.format(name=name, table=name.lower()) for name in ("Order", "Product")]
        write_package("acme_alias", {"models.py": "".join(models) + "Alias = Product\n"})

        result = build_scanner("acme_alias").discover()

        assert [model.__name__ for model in result.models] == ["Order", "Product"]
        assert [cls.__name__ for cls in result.classes] == ["Order", "Product", "Product"]

    def test_classes_of_one_qualified_name_keep_the_module_member_order(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package(
            "acme_homonyms",
            {
                "models.py": (
                    "from loom.core.job import JobCallback\n"
                    "def build(tag):\n"
                    "    class Built(JobCallback):\n"
                    "        pass\n"
                    "    Built.tag = tag\n"
                    "    return Built\n"
                    "Zulu = build('zulu')\n"
                    "Alpha = build('alpha')\n"
                ),
            },
        )

        result = build_scanner("acme_homonyms").discover()

        assert [vars(callback)["tag"] for callback in result.callbacks] == ["alpha", "zulu"]

    def test_a_module_that_fails_to_import_is_named(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_broken", {"broken.py": "raise RuntimeError('boom')\n"})

        scanner = build_scanner("acme_broken")
        with pytest.raises(ConfigError, match="acme_broken.broken") as error:
            scanner.discover()

        assert isinstance(error.value.__cause__, RuntimeError)

    @pytest.mark.parametrize("entry", ["acme_missing", "acme_missing.models", "acme_held.models"])
    def test_a_missing_package_points_at_code_path(
        self, write_package: PackageWriter, build_scanner: ScannerFactory, entry: str
    ) -> None:
        write_package("acme_held", {})
        scanner = build_scanner(entry)

        hint = "set app.code_path .* first configuration file .'src' by default"
        with pytest.raises(ConfigError, match=f"module '{entry}'.*{hint}"):
            scanner.discover()

    def test_a_missing_dependency_does_not_point_at_code_path(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_dependent", {"client.py": "import acme_sdk\n"})
        scanner = build_scanner("acme_dependent")

        with pytest.raises(ConfigError, match="No module named 'acme_sdk'$"):
            scanner.discover()

    def test_a_module_entry_is_scanned_alone_and_a_package_entry_walked(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        root = write_package(
            "acme_walked",
            {"deep/__init__.py": "", "deep/m.py": _MODEL.format(name="Deep", table="deep")},
        )
        (root.parent / "acme_alone.py").write_text(_MODEL.format(name="Alone", table="alone"))
        (root.parent / "acme_sibling.py").write_text(_MODEL.format(name="Sibling", table="sibling"))

        result = build_scanner("acme_alone", "acme_walked").discover()

        assert [model.__name__ for model in result.models] == ["Alone", "Deep"]

    def test_a_class_imported_from_outside_the_listed_packages_is_not_collected(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_foreign", {"models.py": _MODEL.format(name="Foreign", table="foreign")})
        write_package(
            "acme_home",
            {
                "models.py": "from acme_foreign.models import Foreign\n"
                + _MODEL.format(name="Home", table="home")
            },
        )

        result = build_scanner("acme_home").discover()

        assert [model.__name__ for model in result.models] == ["Home"]

    def test_the_order_of_the_entries_does_not_change_the_result(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        for name in ("acme_zulu", "acme_alpha", "acme_mike"):
            write_package(name, {"models.py": _MODEL.format(name=name.title(), table=name)})

        forward = build_scanner("acme_alpha", "acme_mike", "acme_zulu").discover()
        shuffled = build_scanner("acme_zulu", "acme_alpha", "acme_mike").discover()

        assert forward == shuffled

    def test_a_directory_with_modules_and_no_init_is_refused_naming_it(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_gap", {"loose/models.py": _MODEL.format(name="Loose", table="loose")})

        scanner = build_scanner("acme_gap")

        with pytest.raises(ConfigError, match=r"acme_gap/loose.*__init__\.py"):
            scanner.discover()

    def test_a_directory_with_no_modules_and_no_init_is_ignored(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_assets", {"static/readme.txt": "x"})

        assert build_scanner("acme_assets").discover().models == ()

    def test_finds_the_models_of_a_compiled_package_through_its_loader(
        self, compiled_package: CompiledPackageInstaller, build_scanner: ScannerFactory
    ) -> None:
        compiled_package(
            {
                "acme_compiled": "",
                "acme_compiled.models": _MODEL.format(name="Top", table="compiled_top"),
                "acme_compiled.nested": "",
                "acme_compiled.nested.deeper": "",
                "acme_compiled.nested.deeper.models": _MODEL.format(
                    name="Deep", table="compiled_deep"
                ),
            }
        )

        result = build_scanner("acme_compiled").discover()

        assert [model.__name__ for model in result.models] == ["Top", "Deep"]

    def test_a_compiled_module_that_fails_to_import_is_named(
        self, compiled_package: CompiledPackageInstaller, build_scanner: ScannerFactory
    ) -> None:
        compiled_package(
            {
                "acme_compiled_broken": "",
                "acme_compiled_broken.nested": "",
                "acme_compiled_broken.nested.broken": "raise RuntimeError('boom')\n",
            }
        )

        scanner = build_scanner("acme_compiled_broken")

        with pytest.raises(ConfigError, match="acme_compiled_broken.nested.broken") as error:
            scanner.discover()

        assert isinstance(error.value.__cause__, RuntimeError)

    def test_orders_installers_by_module_and_qualname(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        installer = "class {name}(Installer):\n    def install(self, container): pass\n"
        header = "from loom.core.di.installer import Installer\n"
        write_package(
            "acme_order",
            {
                "zeta.py": header + installer.format(name="Alpha"),
                "alpha.py": header + installer.format(name="Zeta") + installer.format(name="Beta"),
            },
        )

        result = build_scanner("acme_order").discover()

        assert [(cls.__module__, cls.__name__) for cls in result.installers] == [
            ("acme_order.alpha", "Beta"),
            ("acme_order.alpha", "Zeta"),
            ("acme_order.zeta", "Alpha"),
        ]


_CALLBACK = (
    "from loom.core.job.callback import JobCallback\n"
    "class {name}(JobCallback):\n"
    "    def on_success(self, job_id, result, **context): pass\n"
)


class TestCallbackScan:
    @pytest.mark.parametrize(
        "files",
        [
            pytest.param({"callbacks.py": _CALLBACK.format(name="AcmeCallback")}, id="flat"),
            pytest.param(
                {
                    "nested/__init__.py": "",
                    "nested/deeper/__init__.py": "",
                    "nested/deeper/callbacks.py": _CALLBACK.format(name="AcmeCallback"),
                },
                id="nested",
            ),
        ],
    )
    def test_finds_a_callback_at_any_depth(
        self, write_package: PackageWriter, files: dict[str, str], build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_callbacks", files)

        result = build_scanner("acme_callbacks").discover()

        assert [callback.__name__ for callback in result.callbacks] == ["AcmeCallback"]

    def test_skips_the_base_abstract_classes_and_reexports(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package(
            "acme_callback_filters",
            {
                "__init__.py": "from .callbacks import Concrete\n",
                "callbacks.py": (
                    "from abc import ABC, abstractmethod\n"
                    "from loom.core.job.callback import JobCallback\n"
                    "class AbstractCallback(JobCallback, ABC):\n"
                    "    @abstractmethod\n"
                    "    def on_success(self, job_id, result, **context): ...\n"
                    "class Concrete(AbstractCallback):\n"
                    "    def on_success(self, job_id, result, **context): pass\n"
                ),
                "reexport.py": "from loom.core.job.callback import JobCallback\n",
            },
        )

        result = build_scanner("acme_callback_filters").discover()

        assert [callback.__name__ for callback in result.callbacks] == ["Concrete"]

    def test_orders_callbacks_by_module_and_qualname(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package(
            "acme_callback_order",
            {
                "zeta.py": _CALLBACK.format(name="Alpha"),
                "alpha.py": _CALLBACK.format(name="Zeta") + _CALLBACK.format(name="Beta"),
            },
        )

        result = build_scanner("acme_callback_order").discover()

        assert [(cls.__module__, cls.__name__) for cls in result.callbacks] == [
            ("acme_callback_order.alpha", "Beta"),
            ("acme_callback_order.alpha", "Zeta"),
            ("acme_callback_order.zeta", "Alpha"),
        ]


_JOB = (
    "from loom.core.job.job import Job\n"
    "class AcmeJob(Job[None]):\n"
    "    async def execute(self) -> None: ...\n"
)


_USE_CASE = (
    "from loom.core.use_case.use_case import UseCase\n"
    "class AcmePing(UseCase[object, str]):\n"
    "    async def execute(self) -> str:\n"
    "        return 'pong'\n"
)
_CELERY = "celery:\n  broker_url: memory://\n  result_backend: cache+memory://\n"


class _Adapter:
    def recipe(self, project: Project) -> Recipe:
        return Recipe(profile=SERVER_PROFILE, discovered=project.discovered, lenient=True)

    def mount(self, application: object) -> object:
        return application


class TestProjectScan:
    def test_runs_discovered_installers_in_module_order(
        self, tmp_path: Path, write_package: PackageWriter
    ) -> None:
        write_package(
            "acme_installers",
            {
                "alpha.py": (
                    "from loom.core.di.installer import Installer\n"
                    "class First(Installer):\n"
                    "    def install(self, container): container.register_instance(str, 'first')\n"
                ),
                "beta.py": (
                    "from loom.core.di.installer import Installer\n"
                    "class Second(Installer):\n"
                    "    def install(self, container):\n"
                    "        assert container.resolve(str) == 'first'\n"
                    "        container.register_instance(str, 'second')\n"
                ),
            },
        )
        config = tmp_path / "app.yaml"
        config.write_text("app:\n  name: acme\n  packages: [acme_installers]\n")

        application = Project.load(str(config), environment="test").compose(_Adapter())

        assert application.kernel.container.resolve(str) == "second"

    @pytest.mark.parametrize(
        ("adapter", "sections"),
        [
            pytest.param(lambda: CeleryRuntime(), _CELERY, id="celery"),
            pytest.param(
                lambda: LambdaRuntime(service="worker"),
                "services:\n  worker:\n    runtime: {kind: lambda}\n    trigger:\n"
                "      source: jobs\n      queue:\n        name: jobs\n",
                id="lambda-jobs",
            ),
            pytest.param(
                lambda: FastAPIRuntime(), "stores:\n  default:\n    backend: none\n", id="fastapi"
            ),
            pytest.param(lambda: _Adapter(), "", id="plain"),
        ],
    )
    def test_scans_once_however_many_times_the_components_are_read(
        self,
        tmp_path: Path,
        write_package: PackageWriter,
        monkeypatch: pytest.MonkeyPatch,
        adapter: Callable[[], Any],
        sections: str,
    ) -> None:
        write_package("acme_once", {"jobs.py": _JOB, "cases.py": _USE_CASE})
        config = tmp_path / "app.yaml"
        config.write_text("app:\n  name: acme\n  packages: [acme_once]\n" + sections)
        scans: list[int] = []
        scan = PackageScanner.discover

        def counted(self: PackageScanner, **kwargs: Any) -> AppComponents:
            scans.append(1)
            return scan(self, **kwargs)

        monkeypatch.setattr(PackageScanner, "discover", counted)
        project = Project.load(str(config), environment="test")

        project.compose(adapter())
        project.compose(_Adapter())

        assert len(scans) == 1

    def test_ignores_hidden_and_dunder_directories_without_reading_them(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package(
            "acme_pruned",
            {
                "models.py": _MODEL.format(name="Kept", table="kept"),
                ".hidden/x.py": "raise RuntimeError('never imported')",
                "__snapshots__/x.py": "raise RuntimeError('never imported')",
            },
        )

        result = build_scanner("acme_pruned").discover()

        assert [model.__name__ for model in result.models] == ["Kept"]

    def test_refuses_the_removed_discovery_block(self, tmp_path: Path) -> None:
        config = tmp_path / "app.yaml"
        config.write_text("app:\n  name: acme\n  discovery:\n    mode: modules\n")

        with pytest.raises(ConfigError, match="app.discovery is removed"):
            Project.load(str(config), environment="test")
