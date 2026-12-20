Reference
=========

API reference for Loom public modules. Pages are grouped by domain to make
autodoc output easier to navigate.

Public API
----------

A name is public when a guide shows it or when it is listed in ``__all__`` of a
package on these pages. Internal names may change in a minor release, even if
they can be imported by their module path.

Public names are stable within the 12.x line, with two documented exceptions.
The :doc:`streaming API <api/streaming>` is provisional, and the
:doc:`AI programmatic contracts <api/ai>` are experimental. The authored AI
artifact format is stable. Definitions declaring ``spec_version: 1`` continue
to validate and compile throughout 12.x.

Compiled specs and plans are public to read but provisional: the class name and
its import path stay, while fields may change in 12.x. They are not built by hand.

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
