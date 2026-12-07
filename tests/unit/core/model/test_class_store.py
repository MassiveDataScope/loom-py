from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from loom.core.model.class_store import stored_on_class


class TestPublication:
    def test_overlapping_compilers_return_the_published_value(self) -> None:
        barrier = Barrier(2, timeout=5)

        @stored_on_class("__loom_test_value__")
        def compile_value(model: type) -> object:
            barrier.wait()
            return object()

        class DeferredModel:
            pass

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.map(compile_value, (DeferredModel, DeferredModel))

        assert first is second
