The Trino database
-------------------

Agents writing queries should first read the repository's
`querying skill <https://github.com/open-aviation/pyopensky/blob/master/.agents/skills/pyopensky/SKILL.md>`_
and its Markdown references. The provided functions already apply time and
partition bounds (usually ``hour``, ``day`` for flights). Keep ``cached=True``;
use traffic for post-download processing. Custom SQL needs its own bounds.

.. autoclass:: pyopensky.trino.Trino
    :members:
    :inherited-members:
    :no-undoc-members:
    :show-inheritance:
