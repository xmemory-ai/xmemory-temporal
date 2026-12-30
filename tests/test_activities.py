"""Activities in isolation, via ``ActivityEnvironment``."""

import dataclasses
import json
import warnings
from datetime import timedelta

import httpx
import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from xmemory_temporal import XmemoryConfig, XmemoryTimeouts, errors
from xmemory_temporal.activities import XmemoryActivities
from xmemory_temporal.client_factory import open_instance
from xmemory_temporal.dto import ReadInput, WriteInput, WriteStatusInput

from .fakes import FakeXmemoryInstance, api_error


def _acts(instance: FakeXmemoryInstance) -> XmemoryActivities:
    acts = XmemoryActivities(XmemoryConfig(instance_id="inst-1"))
    acts.bind(instance)
    return acts


async def test_read_projects_result() -> None:
    fake = FakeXmemoryInstance(read_answer="Alice likes tea")
    acts = _acts(fake)
    out = await ActivityEnvironment().run(acts.read, ReadInput(query="what does Alice like?"))
    assert out.reader_result == "Alice likes tea"
    assert fake.count("read") == 1


async def test_write_projects_write_id() -> None:
    fake = FakeXmemoryInstance()
    acts = _acts(fake)
    out = await ActivityEnvironment().run(acts.write, WriteInput(text="Alice likes tea"))
    assert out.write_id == "w1"


async def test_write_start_returns_id() -> None:
    fake = FakeXmemoryInstance()
    acts = _acts(fake)
    out = await ActivityEnvironment().run(acts.write_start, WriteInput(text="x"))
    assert out.write_id == "w1"


@pytest.mark.parametrize("activity_name", ["write", "write_start"])
@pytest.mark.parametrize("request_logic", [None, "fast", "deep"])
@pytest.mark.parametrize("config_logic", [None, "fast", "deep"])
async def test_text_write_sends_no_extraction_logic(
    activity_name: str, request_logic: str | None, config_logic: str | None
) -> None:
    # xmemory runs one extraction pipeline for every write, so no mode goes out,
    # whatever the request or the worker config carries.
    fake = FakeXmemoryInstance()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        config = XmemoryConfig(instance_id="inst-1", default_extraction_logic=config_logic)
    acts = XmemoryActivities(config)
    acts.bind(fake)
    await ActivityEnvironment().run(
        getattr(acts, activity_name), WriteInput(text="Alice likes tea", extraction_logic=request_logic)
    )
    assert fake.calls[-1].method == ("write" if activity_name == "write" else "write_async")
    assert "extraction_logic" not in fake.calls[-1].kwargs


async def test_the_real_client_puts_no_extraction_logic_on_the_wire() -> None:
    # The test above sees what reaches the client. This one reads the bodies the SDK
    # builds, where an SDK that filled in a mode of its own would show it.
    bodies: list[tuple[str, dict[str, object]]] = []

    def answer(request: httpx.Request) -> httpx.Response:
        bodies.append((request.url.path, json.loads(request.content)))
        return httpx.Response(200, json={"ids": [], "items": [{"write_id": "w1", "trace_id": "t1"}], "errors": []})

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        config = XmemoryConfig(instance_id="inst-1", default_extraction_logic="deep")
    transport = httpx.AsyncClient(transport=httpx.MockTransport(answer), base_url="https://api.example.test")
    async with transport, open_instance(config, api_key="k", http_client=transport) as instance:
        acts = XmemoryActivities(config)
        acts.bind(instance)
        for activity in (acts.write, acts.write_start):
            await ActivityEnvironment().run(activity, WriteInput(text="Alice likes tea", extraction_logic="fast"))

    sent = [(path, body.get("text"), "extraction_logic" in body) for path, body in bodies]
    assert sent == [
        ("/instances/inst-1/write", "Alice likes tea", False),
        ("/instances/inst-1/write_async", "Alice likes tea", False),
    ]


async def test_write_status_projects_enum_to_str() -> None:
    from xmemory._models import WriteQueueStatus  # type: ignore[import-not-found]

    fake = FakeXmemoryInstance()
    fake.status_sequence([WriteQueueStatus.PROCESSING])
    acts = _acts(fake)
    out = await ActivityEnvironment().run(acts.write_status, WriteStatusInput(write_id="w1"))
    assert out.write_status == "processing"  # plain str, no enum in history


async def test_client_error_becomes_application_error() -> None:
    fake = FakeXmemoryInstance()
    fake.fail_write_times(1, api_error(status=401, code="UNAUTHORIZED"))
    acts = _acts(fake)
    with pytest.raises(ApplicationError) as ei:
        await ActivityEnvironment().run(acts.write, WriteInput(text="x"))
    assert ei.value.type == errors.TYPE_AUTH_FAILED
    assert ei.value.non_retryable is True


async def test_unbound_activity_fails_fast_non_retryable() -> None:
    # An unbound client is a configuration error — it must fail fast, not retry.
    acts = XmemoryActivities(XmemoryConfig(instance_id="inst-1"))
    with pytest.raises(ApplicationError) as ei:
        await ActivityEnvironment().run(acts.read, ReadInput(query="q"))
    assert ei.value.type == errors.TYPE_NOT_BOUND
    assert ei.value.non_retryable is True


def test_activity_names_are_pinned() -> None:
    # These literals are baked into recorded workflow histories; renaming a
    # constant breaks replay of in-flight workflows, so a change must fail HERE.
    from xmemory_temporal import activities

    assert activities.ACTIVITY_READ == "xmemory_read"
    assert activities.ACTIVITY_WRITE == "xmemory_write"
    assert activities.ACTIVITY_WRITE_START == "xmemory_write_start"
    assert activities.ACTIVITY_WRITE_STATUS == "xmemory_write_status"


async def test_binding_is_per_context_not_shared() -> None:
    # One XmemoryActivities is shared across every Worker built from a Client.
    # Two concurrent run-contexts binding DIFFERENT clients must not clobber each
    # other (the old shared attribute was last-bind-wins). With the ContextVar,
    # each context — copied at task creation — resolves its own instance.
    import asyncio

    acts = XmemoryActivities(XmemoryConfig(instance_id="inst-1"))
    fake_a, fake_b = FakeXmemoryInstance(), FakeXmemoryInstance()
    resolved: dict[str, object] = {}

    async def run_context(name: str, fake: FakeXmemoryInstance) -> None:
        token = acts.bind(fake)
        try:
            await asyncio.sleep(0.01)  # force the two tasks to interleave
            resolved[name] = acts.instance
        finally:
            acts.unbind(token)

    await asyncio.gather(
        asyncio.create_task(run_context("a", fake_a)),
        asyncio.create_task(run_context("b", fake_b)),
    )
    assert resolved["a"] is fake_a
    assert resolved["b"] is fake_b


def _failure_chain_text(failure) -> str:
    parts = [failure.message, failure.stack_trace]
    if failure.HasField("cause"):
        parts.append(_failure_chain_text(failure.cause))
    return " ".join(p for p in parts if p)


async def test_no_transport_detail_in_serialized_failure_chain() -> None:
    # The raw transport string must not reach the failure Temporal
    # persists to cleartext history — not in the message AND not in the cause
    # chain. `raise ... from None` drops __cause__ and suppresses __context__;
    # `from exc` (or a bare raise) would re-leak the unsanitized XmemoryAPIError.
    from temporalio.api.failure.v1 import Failure
    from temporalio.converter import DefaultFailureConverter, DefaultPayloadConverter
    from xmemory._exceptions import XmemoryAPIError

    leaky = XmemoryAPIError("Connection error: host='internal-db.local' port=5432", status=None, code=None)
    fake = FakeXmemoryInstance()
    fake.fail_write_times(1, leaky)
    acts = _acts(fake)
    with pytest.raises(ApplicationError) as ei:
        await ActivityEnvironment().run(acts.write, WriteInput(text="x"))

    assert ei.value.__cause__ is None  # `from None` dropped the raw cause

    failure = Failure()
    DefaultFailureConverter().to_failure(ei.value, DefaultPayloadConverter(), failure)
    text = _failure_chain_text(failure)
    assert "internal-db.local" not in text
    assert "5432" not in text


async def test_client_timeout_tracks_the_activity_deadline() -> None:
    # The invariant this redesign exists for: the client budget derives from the
    # deadline Temporal assigned this attempt, so a workflow that lowers its
    # start_to_close lowers the client timeout with it. Previously the client
    # read a separate worker-side number and a short workflow budget silently
    # inverted the order (Temporal abandoning the attempt while httpx ran on).
    fake = FakeXmemoryInstance(read_answer="ok")
    acts = _acts(fake)

    for budget in (timedelta(seconds=3), timedelta(seconds=45), timedelta(seconds=120)):
        env = ActivityEnvironment()
        env.info = dataclasses.replace(env.info, start_to_close_timeout=budget)
        await env.run(acts.read, ReadInput(query="q"))
        used = fake.calls[-1].kwargs["timeout"]
        assert used < budget.total_seconds(), f"client must give up first for a {budget} budget"


async def test_client_timeout_raises_without_a_deadline() -> None:
    # Temporal requires one of the two close timeouts, so this is unreachable in
    # practice; assert the *typed* failure rather than merely "something raised",
    # because to_application_error would turn a re-mapped one into a retryable
    # XmemoryUnknown and retry a misconfiguration that can never come good.
    fake = FakeXmemoryInstance(read_answer="ok")
    acts = _acts(fake)
    env = ActivityEnvironment()
    env.info = dataclasses.replace(
        env.info,
        start_to_close_timeout=None,
        schedule_to_close_timeout=None,
    )

    with pytest.raises(ApplicationError) as ei:
        await env.run(acts.read, ReadInput(query="q"))

    assert ei.value.type == errors.TYPE_NO_DEADLINE
    assert ei.value.non_retryable is True
    assert fake.calls == []


async def test_schedule_to_close_alone_is_a_valid_deadline() -> None:
    # The only shape that reaches the second half of the `or`.
    fake = FakeXmemoryInstance(read_answer="ok")
    acts = _acts(fake)
    env = ActivityEnvironment()
    budget = timedelta(seconds=45)
    env.info = dataclasses.replace(
        env.info,
        start_to_close_timeout=None,
        schedule_to_close_timeout=budget,
    )

    await env.run(acts.read, ReadInput(query="q"))

    used = fake.calls[-1].kwargs["timeout"]
    assert used < budget.total_seconds(), "the client must still give up first"


def test_workflow_defaults_match_the_shared_timeout_defaults() -> None:
    # Guards the drift that caused the original defect: the workflow facade and
    # XmemoryTimeouts must not grow independent copies of these numbers again.
    import inspect

    from xmemory_temporal import xmemory_for_workflow

    params = inspect.signature(xmemory_for_workflow).parameters
    t = XmemoryTimeouts()
    assert params["read_timeout"].default == t.read
    assert params["write_timeout"].default == t.write
    assert params["write_start_timeout"].default == t.write_start
    assert params["write_status_timeout"].default == t.write_status


async def test_structured_mutations_skip_extraction() -> None:
    # A structured write carries its own primary keys, so the client gets the
    # mutations verbatim and no extraction_logic: the server applies it without
    # running the extractor, which is what makes it deterministic to retry.
    fake = FakeXmemoryInstance()
    acts = _acts(fake)
    mutations = [
        {
            "object_mutation": {
                "object_type": "Customer",
                "update": {"key": {"customer_id": "c-1"}, "values": {"tier": "gold"}},
            }
        }
    ]
    await ActivityEnvironment().run(acts.write, WriteInput(structured_mutations=mutations))
    call = fake.calls[-1]
    assert call.kwargs["structured_mutations"] == mutations
    assert "extraction_logic" not in call.kwargs
    assert call.text_or_query == ""


async def test_text_write_sends_no_structured_mutations() -> None:
    fake = FakeXmemoryInstance()
    acts = _acts(fake)
    await ActivityEnvironment().run(acts.write, WriteInput(text="Alice likes tea"))
    assert "structured_mutations" not in fake.calls[-1].kwargs


def test_write_input_payload_with_extraction_logic_still_decodes() -> None:
    # Activity inputs scheduled by 1.1.0 carry extraction_logic; a worker running
    # this build must still decode them.
    from temporalio.api.common.v1 import Payload
    from temporalio.converter import DataConverter

    payload = Payload(
        metadata={"encoding": b"json/plain"},
        data=b'{"diff_engine":null,"extraction_logic":"deep","structured_mutations":null,"text":"remember this"}',
    )
    [decoded] = DataConverter.default.payload_converter.from_payloads([payload], [WriteInput])
    assert decoded == WriteInput(text="remember this", extraction_logic="deep")


_WHEN_AND_WHERE = {"reference_date": "2026-03-04", "locale": "de-DE", "timezone": "Europe/Berlin"}


@pytest.mark.parametrize("activity_name", ["write", "write_start"])
@pytest.mark.parametrize("structured", [False, True], ids=["text", "structured"])
async def test_a_write_hands_the_client_when_and_where_it_was_said(activity_name: str, structured: bool) -> None:
    # A text or a structured write alike: each of the three reaches the client as given.
    fake = FakeXmemoryInstance()
    acts = _acts(fake)
    request = (
        WriteInput(structured_mutations=[{"object_mutation": {"object_type": "Customer"}}])
        if structured
        else WriteInput(text="x")
    )
    said = dataclasses.replace(request, reference_date="2026-03-04", locale="de-DE", timezone="Europe/Berlin")
    await ActivityEnvironment().run(getattr(acts, activity_name), said)
    assert {name: fake.calls[-1].kwargs.get(name) for name in _WHEN_AND_WHERE} == _WHEN_AND_WHERE


@pytest.mark.parametrize("activity_name", ["write", "write_start"])
async def test_a_write_sends_only_what_it_names_of_when_and_where(activity_name: str) -> None:
    fake = FakeXmemoryInstance()
    acts = _acts(fake)
    await ActivityEnvironment().run(getattr(acts, activity_name), WriteInput(text="Alice likes tea", locale="en-GB"))
    assert fake.calls[-1].kwargs.get("locale") == "en-GB"
    assert "reference_date" not in fake.calls[-1].kwargs
    assert "timezone" not in fake.calls[-1].kwargs


@pytest.mark.parametrize("activity_name", ["write", "write_start"])
async def test_a_write_naming_them_empty_sends_none(activity_name: str) -> None:
    fake = FakeXmemoryInstance()
    acts = _acts(fake)
    empty = WriteInput(text="Alice likes tea", reference_date="", locale="", timezone="")
    await ActivityEnvironment().run(getattr(acts, activity_name), empty)
    assert not set(_WHEN_AND_WHERE) & set(fake.calls[-1].kwargs)


async def test_the_real_client_puts_when_and_where_on_the_wire() -> None:
    # The bodies the SDK builds: the three go out as given, and a write that names
    # none of them sends none.
    bodies: list[dict[str, object]] = []

    def answer(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"ids": [], "items": [{"write_id": "w1", "trace_id": "t1"}], "errors": []})

    config = XmemoryConfig(instance_id="inst-1")
    transport = httpx.AsyncClient(transport=httpx.MockTransport(answer), base_url="https://api.example.test")
    async with transport, open_instance(config, api_key="k", http_client=transport) as instance:
        acts = XmemoryActivities(config)
        acts.bind(instance)
        for activity in (acts.write, acts.write_start):
            await ActivityEnvironment().run(
                activity,
                WriteInput(
                    text="Alice likes tea", reference_date="2026-03-04", locale="de-DE", timezone="Europe/Berlin"
                ),
            )
        await ActivityEnvironment().run(acts.write, WriteInput(text="Alice likes tea"))

    sent = [{name: body.get(name) for name in _WHEN_AND_WHERE} for body in bodies]
    assert sent[:2] == [_WHEN_AND_WHERE, _WHEN_AND_WHERE]
    assert not set(_WHEN_AND_WHERE) & set(bodies[2])


def test_write_input_payload_from_before_1_3_still_decodes() -> None:
    # Activity inputs scheduled by 1.2.x carry none of the three; a worker running
    # this build reads them as not set.
    from temporalio.api.common.v1 import Payload
    from temporalio.converter import DataConverter

    payload = Payload(
        metadata={"encoding": b"json/plain"},
        data=b'{"diff_engine":null,"extraction_logic":null,"structured_mutations":null,"text":"remember this"}',
    )
    [decoded] = DataConverter.default.payload_converter.from_payloads([payload], [WriteInput])
    assert decoded == WriteInput(text="remember this")
    assert (decoded.reference_date, decoded.locale, decoded.timezone) == (None, None, None)
