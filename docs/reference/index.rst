Reference
=========

API reference for Loom public modules. Pages are grouped by domain to make
autodoc output easier to navigate.

Public API
----------

A name is public, and stable within the 12.x line, when a guide shows it or
when it is listed in ``__all__`` of a package on these pages. Anything else is
internal, even if it can be imported by its module path, and may change in a
minor release. The streaming API is provisional: it may change within 12.x.

.. toctree::
   :maxdepth: 2

   cli
   api/core
   api/etl
   api/streaming
   api/repository
   api/rest
   api/ai
   api/testing
