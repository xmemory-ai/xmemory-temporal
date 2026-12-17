"""Workflow definitions used across the integration tests.

Kept in one module so the same workflows are registered by every test and the
replayer sees a stable set of workflow types.
"""

from datetime import date, datetime, timedelta, timezone
from typing import Any

from temporalio import activity, workflow

with workflow.unsafe.imports_passed_through():
    from xmemory_temporal import xmemory_for_workflow


@workflow.defn
class ReadWorkflow:
    @workflow.run
    async def run(self, query: str) -> Any:
        # `reader_result` is Any — a natural-language string or a structured
        # object depending on read mode and schema. Return it as-is (annotated
        # Any) so the client decodes whatever the backend actually sent; a `str`
        # annotation would crash the client decode on a dict answer.
        mem = xmemory_for_workflow()
        out = await mem.read(query)
        return out.reader_result


@workflow.defn
class WriteWorkflow:
    @workflow.run
    async def run(self, text: str) -> str:
        mem = xmemory_for_workflow()
        out = await mem.write(text)
        return out.write_id


@workflow.defn
class OptInRetryWriteWorkflow:
    """Writes with an explicit retryable policy — the opt-in path for schemas
    whose primary keys are literal/deterministic (safe to retry)."""

    @workflow.run
    async def run(self, text: str) -> str:
        from temporalio.common import RetryPolicy

        mem = xmemory_for_workflow(
            write_retry_policy=RetryPolicy(
                initial_interval=timedelta(seconds=1), backoff_coefficient=2.0, maximum_attempts=3
            )
        )
        out = await mem.write(text)
        return out.write_id


@workflow.defn
class DurableWriteWorkflow:
    @workflow.run
    async def run(self, text: str) -> str:
        mem = xmemory_for_workflow()
        out = await mem.write_durable(
            text,
            poll_interval=timedelta(seconds=1),
            max_wait=timedelta(minutes=15),
        )
        return out.write_status


@workflow.defn
class ReadThenWriteWorkflow:
    """Two logical ops in one workflow — exercises per-op scheduling counts."""

    @workflow.run
    async def run(self, text: str) -> str:
        mem = xmemory_for_workflow()
        await mem.read("before")
        out = await mem.write(text)
        return out.write_id


@workflow.defn
class DoubleWriteWorkflow:
    """A sensitivity control for the side-effects test.

    It issues two logical writes with a durable wait between them (so the
    forced-replay harness genuinely re-runs the workflow across the eviction).
    A correct, replay-safe implementation must report *exactly two* writes — no
    more (replay must not duplicate) and no fewer (both must happen). It is what
    proves the harness's "exactly one" assertion for a single write is not
    vacuously true: the same harness reports two when there are two.
    """

    @workflow.run
    async def run(self, text: str) -> int:
        mem = xmemory_for_workflow()
        await mem.write(f"{text} (1)")
        await workflow.sleep(timedelta(seconds=1))
        await mem.write(f"{text} (2)")
        return 2


# --- interceptor test fixtures (kept here so the workflow module the sandbox
#     imports never pulls in the client / fakes at top level) --------------


@activity.defn(name="user_activity")
async def user_activity(payload: str) -> str:
    """A plain user activity the auto-capture interceptor should observe."""
    return f"handled: {payload}"


@workflow.defn
class UserWorkflow:
    @workflow.run
    async def run(self, payload: str) -> str:
        return await workflow.execute_activity("user_activity", payload, start_to_close_timeout=timedelta(seconds=30))


@workflow.defn
class ShortDeadlineUserWorkflow:
    """The same activity on a deadline too tight to fit a capture enqueue."""

    @workflow.run
    async def run(self, payload: str) -> str:
        return await workflow.execute_activity("user_activity", payload, start_to_close_timeout=timedelta(seconds=1))


@workflow.defn
class ZeroPollDurableWriteWorkflow:
    """Durable write with an explicit zero poll interval.

    `timedelta(0)` is falsy, so a `default or ...` resolution would silently
    replace it with 2s. The test reads the timer durations out of history to
    prove the explicit zero survived.
    """

    @workflow.run
    async def run(self, text: str) -> str:
        mem = xmemory_for_workflow()
        out = await mem.write_durable(
            text,
            poll_interval=timedelta(0),
            max_poll_interval=timedelta(0),
            max_wait=timedelta(minutes=15),
        )
        return out.write_status


@workflow.defn
class ExtractionLogicWorkflow:
    """Passes ``extraction_logic`` explicitly and through the old ``"deep"`` default.

    A history recorded from it by release 1.1.0 is checked in, so this exact body
    must keep replaying against later builds: leave it unchanged.
    """

    @workflow.run
    async def run(self, text: str) -> str:
        mem = xmemory_for_workflow()
        await mem.write(text, extraction_logic="fast")
        out = await mem.write_durable(text, poll_interval=timedelta(seconds=1))
        return out.write_status


@workflow.defn
class WhenAndWhereWorkflow:
    """Writes saying when and where they were said, by a ``date``, then one naming none, one by a ``datetime`` whose
    own day is a day before its day in UTC, and one naming all three empty."""

    @workflow.run
    async def run(self, text: str) -> str:
        mem = xmemory_for_workflow()
        when = date(2026, 3, 4)
        await mem.write(text, reference_date=when, locale="de-DE", timezone="Europe/Berlin")
        out = await mem.write_durable(
            text, reference_date="2026-03-04", locale="de-DE", timezone="Europe/Berlin", poll_interval=timedelta(0)
        )
        await mem.write(text)
        await mem.write(text, reference_date=datetime(2026, 3, 4, 23, 30, tzinfo=timezone(timedelta(hours=-5))))
        await mem.write(text, reference_date="", locale="", timezone="")
        return out.write_status
