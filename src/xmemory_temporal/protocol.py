"""The client methods this plugin uses, as a structural Protocol.

Depending on the handful we call, rather than on ``AsyncInstanceAPI`` itself,
keeps client API churn from breaking us and lets tests substitute a fake with no
patching.
"""

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class XmemoryInstanceProtocol(Protocol):
    """Structurally satisfied by ``xmemory.AsyncInstanceAPI``.

    Returns are ``Any``: vendor models are mapped to our DTOs at the activity
    boundary (see ``dto.py``).
    """

    async def read(
        self,
        query: str,
        *,
        read_mode: Any = ...,
        scope: Any = ...,
        read_id: str | None = ...,
        timeout: float | None = ...,
    ) -> Any: ...

    # `diff_engine` is left out of both writes: the SDK accepts it but keeps it out of its typed signature, and the
    # activities pass it by keyword only when a caller sets it.
    async def write(
        self,
        text: str = ...,
        *,
        structured_mutations: Any = ...,
        # Accepted and ignored by the SDK; this package never passes it.
        extraction_logic: Any = ...,
        reference_date: Any = ...,
        locale: str | None = ...,
        timezone: str | None = ...,
        timeout: float | None = ...,
    ) -> Any: ...

    async def write_async(
        self,
        text: str = ...,
        *,
        structured_mutations: Any = ...,
        # Accepted and ignored by the SDK; this package never passes it.
        extraction_logic: Any = ...,
        reference_date: Any = ...,
        locale: str | None = ...,
        timezone: str | None = ...,
        timeout: float | None = ...,
    ) -> Any: ...

    async def write_status(self, write_id: str, *, timeout: float | None = ...) -> Any: ...
