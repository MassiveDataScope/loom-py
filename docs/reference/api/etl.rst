ETL API
=======

Entrypoints and Runtime Contracts
---------------------------------

.. autosummary::
   :toctree: generated

   loom.etl.runner
   loom.etl.deployment
   loom.etl.compiler
   loom.etl.executor
   loom.etl.ports

Declarative Authoring
---------------------

.. autosummary::
   :toctree: generated

   loom.etl.declarative
   loom.etl.declarative.source
   loom.etl.declarative.target
   loom.etl.declarative.expr
   loom.etl.pipeline
   loom.etl.schema

Execution Infrastructure
------------------------

.. autosummary::
   :toctree: generated

   loom.etl.storage
   loom.etl.temp
   loom.etl.lineage
   loom.etl.lineage.sinks
   loom.etl.event
   loom.etl.maintenance

Backends
--------

.. autosummary::
   :toctree: generated

   loom.etl.engines.polars.engine
   loom.etl.engines.polars.dtype
   loom.etl.engines.spark.engine
   loom.etl.engines.spark.dtype

Testing
-------

.. autosummary::
   :toctree: generated

   loom.etl.testing
   loom.etl.testing.spark
