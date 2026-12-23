REST API
========

Every REST and HTTP name is imported from the module that defines it. The packages
``loom.rest``, ``loom.http``, ``loom.http.auth`` and ``loom.http.fastapi``
export nothing themselves. Import ``PaginationMode`` from
:mod:`loom.core.stores.repository`.

REST declarations
-----------------

.. autosummary::
   :toctree: generated

   loom.rest.model
   loom.rest.autocrud

Application
-----------

.. autosummary::
   :toctree: generated

   loom.http.fastapi.app
   loom.http.fastapi.runtime

Extension points
----------------

.. autosummary::
   :toctree: generated

   loom.http.middleware
   loom.http.auth.abc
   loom.http.auth.errors
   loom.http.auth.middleware

JWT
---

.. autosummary::
   :toctree: generated

   loom.http.auth.config
   loom.http.auth.keys
   loom.http.auth.issuer

Errors
------

.. autosummary::
   :toctree: generated

   loom.http.errors

Log events and deploy checks
----------------------------

.. autosummary::
   :toctree: generated

   loom.rest.event
   loom.http.event
   loom.rest.checks
