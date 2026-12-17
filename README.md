# xmemory-temporal

Durable agent memory for [Temporal](https://temporal.io) — add
[xmemory](https://xmemory.ai) reads and writes to your workflows as replay-safe
Temporal Activities, with one plugin line on your Worker.

> An agent's memory is exactly the state you don't want to lose when a worker
> crashes mid-turn. Putting xmemory behind Temporal makes a memory write a
> durable step: it survives process death, redeploys, and rolling upgrades, and
> Temporal — not your code — owns its retries and timeouts.

A TypeScript port with the same API ships as
[`@xmemory/temporal`](https://github.com/xmemory-ai/xmemory-temporal-ts).

## What you get

- **Memory as Activities.** `read`, `write`, `write_async` + `write_status` run
  as Activities (all I/O stays out of workflow code, so workflows replay
  deterministically).
- **A durable write.** `write_durable(text)` enqueues a write and polls it
  to completion from the workflow, so a multi-minute extraction survives worker
  restarts — the poll state lives in workflow history, not a worker process.
- **A near-zero-diff migration.** The workflow-side handle mirrors the plain
  xmemory client's methods, so agent code that already calls `inst.read(...)` /
  `inst.write(...)` keeps working — it just dispatches to an Activity.
- **Temporal-owned retries and timeouts.** xmemory errors map to typed
  `ApplicationError`s with retryable/non-retryable verdicts, so you can tune
  `RetryPolicy` against stable error-type strings.
- **Opt-in auto-capture** of activity results into memory, via an Activity
  interceptor that never touches the replay path.

## Install

```bash
pip install xmemory-temporal
```

Requires Python 3.10+ and `temporalio` 1.30+.

**Extraction settings** (1.2.0). The plugin sends no extraction mode: `default_extraction_logic`
and the `extraction_logic` arguments are accepted, ignored and deprecated. 1.2.0 needs `xmemory-ai`
0.28.2 or later, the first release that sends no mode when none is passed, and an xmemory API that
extracts every text write the same way, as api.xmemory.ai does since 30 November 2026. An older
self-hosted API runs its own default extraction for a write that names none.

**When and where a write was said** (1.3.0). `write`, `write_async_start` and `write_durable` take
`reference_date` (a `date`, a `datetime` sending its own day, or a `YYYY-MM-DD` string), `locale`
(a language and region tag such as `de-DE`) and `timezone` (an IANA zone such as `Europe/Berlin`),
and hand each to the client only when given and not empty, for a text or a structured write alike.
The API accepts a fixed set of locale tags: a bare language such as `en`, or a tag outside that
set, is refused before anything is written, and the write fails without a retry. The locale and the
zone read only the values the write gives to a field that declares a matching `format`, never a
stored one. `reference_date` reads a text write only, as structured mutations give their dates in
full, and the zone also dates a text write that names no `reference_date`. `workflow.now()` is
in UTC: for the day in the write's zone, compute it outside the workflow (where you start it, or
in an activity) and pass it in as a `YYYY-MM-DD` string. 1.3.0 needs `xmemory-ai` 2.1.0 or
later, and an xmemory API that predates `locale` and `timezone` refuses a write that names them.

## Quickstart

Register the plugin on your **Client**; the Worker inherits it automatically:

```python
from temporalio.client import Client
from temporalio.worker import Worker
from xmemory_temporal import XmemoryConfig, XmemoryPlugin

config = XmemoryConfig(instance_id="<your-instance-id>")  # reads XMEM_API_KEY from the env
plugin = XmemoryPlugin(config)

client = await Client.connect("localhost:7233", plugins=[plugin])
# The Worker inherits the client's plugins automatically — do NOT pass it again here.
worker = Worker(client, task_queue="my-agent", workflows=[MyWorkflow])
```

Then call memory from inside a workflow:

```python
from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from xmemory_temporal import xmemory_for_workflow

@workflow.defn
class MyWorkflow:
    @workflow.run
    async def run(self, user_name: str, user_message: str) -> str:
        mem = xmemory_for_workflow()
        # A memory store has no ambient "current user" — name whom the fact is
        # about, then recall by that name (or pass scope= to bind to a record).
        await mem.write_durable(f"{user_name}: {user_message}")   # durable, survives restarts
        answer = await mem.read(f"what do we know about {user_name}?")
        return str(answer.reader_result)                          # reader_result is Any
```

> **Register the plugin once, never twice.** Put it on the Client
> (`Client.connect(plugins=[plugin])`); the Worker inherits its client's plugins,
> so do *not* also pass it to `Worker(...)`, which registers the activities twice
> and fails with "More than one activity named xmemory_read". (Worker-only also
> works; just never both.)

Runnable end-to-end scripts live in [`examples/`](./examples): create an instance
with a schema, run a worker, and drive a support-agent workflow. They call
`worker.run()` directly to stay readable. In production, install SIGINT/SIGTERM
handlers so a deploy drains the worker instead of killing it mid-activity; see
[Temporal's worker shutdown guidance](https://docs.temporal.io/encyclopedia/workers/worker-shutdown#graceful-shutdown).

## Timeouts

**The workflow owns every activity budget.** `xmemory_for_workflow()` sets each
call's `start_to_close_timeout`, and the activity derives its xmemory client
timeout from the deadline Temporal actually assigned it, always a margin below,
so the client gives up first and you get an attributable xmemory error instead of
an opaque Temporal activity timeout.

```python
from datetime import timedelta

mem = xmemory_for_workflow(
    read_timeout=timedelta(seconds=60),     # a slow read on a large instance
    write_timeout=timedelta(minutes=5),
)
```

Because the client timeout is *derived* rather than configured separately, the
two can never disagree: lowering a workflow's budget lowers the client's with it.
`XmemoryTimeouts` supplies the defaults for any budget you do not set;
`XmemoryConfig(client_margin_seconds=...)` tunes the gap between the two.

## Durable writes

`write_durable(text)` enqueues a write and polls it to completion from the
workflow, so the wait is a Temporal timer in server-side history rather than a
blocked activity slot. Redeploy the worker fleet mid-write and nothing is lost:
the poll loop resumes on the new worker and completes.

```python
status = await mem.write_durable(text, max_wait=timedelta(minutes=15))
```

Each poll adds an activity and a timer to workflow history: roughly 105 events at
the defaults (15 minutes), about 1,500 for a four-hour wait. A long `max_wait`
with a short `max_poll_interval` can approach Temporal's per-workflow event
limit, and the loop logs a warning once Temporal itself suggests continuing as
new. This helper cannot call `continue_as_new` for you, since it runs inside
*your* workflow and restarting that would discard your state. For multi-hour
waits, run `write_durable` in a child workflow, where continue-as-new is yours to
use.

For the fire-and-forget pattern (kick off several writes, keep working, join
before the turn ends), `write_async_start()` and `write_status()` are public too.

## Credentials never reach workflow history

The config holds the **name** of the environment variable that supplies the API
key (`XMEM_API_KEY` by default), never the key itself — so nothing secret is ever
serialized into activity arguments, which Temporal persists in the clear. Pass
the key in-process instead with `XmemoryPlugin(config, api_key=...)` if you
prefer.

**Your memory text and queries, however, *are* in history.** The query you `read`
and the text you `write` are activity inputs, and the error mapping keeps raw
transport strings out of failure *messages* (a failed durable write carries the
server's reason in the error `details`, not the cleartext history title) — but the
inputs themselves, and the `reader_result`, are persisted to cleartext Temporal
history and shown in the Web UI. `include_content_in_summary=False` (the default) only keeps content out of
the one-line activity *summary*; it does not remove it from the payload. If your
memory text is sensitive, install a Temporal **Payload Codec** to encrypt
payloads at the edge — this plugin deliberately does not impose one, since a
codec applies namespace-wide to every payload, not just xmemory's.

## Replay safety and idempotency

Two things keep memory operations correct under retries and replay:

- **Replay never re-issues an operation.** All I/O is in Activities; workflow
  code only schedules Activities and sleeps. Temporal replays workflow code but
  never re-runs a completed Activity, so a replay never repeats a memory read or
  write. The suite proves this with a forced-replay (`max_cached_workflows=0`)
  side-effects test.
- **Writes default to at-most-once.** It is tempting to lean on xmemory's
  primary-key dedup to make retries safe — a re-write of the same fact should
  update the same record. But **PK extraction is non-deterministic**: xmemory
  authors primary keys with a model that can normalize the same value differently
  across runs (e.g. `Dr. Robert Kim` vs `Robert Kim`), and a disagreement forks
  the entity into a **new** row. So a lost-response retry can duplicate. Rather
  than risk that silently, write Activities default to `maximum_attempts=1`: a
  failed write is surfaced to your workflow, which decides to retry, compensate,
  or fail. Reads and status-polls (idempotent) retry generously.

**Structured writes are the reliable way to make a write retryable.** Pass
explicit mutations instead of free text and the primary key is one you supply, so
nothing is extracted and re-applying the write is deterministic:

```python
mem = xmemory_for_workflow(write_retry_policy=RetryPolicy(maximum_attempts=3))
await mem.write(
    structured_mutations=[
        {
            "object_mutation": {
                "object_type": "Customer",
                "update": {"key": {"customer_id": "c-1"}, "values": {"tier": "gold"}},
            }
        }
    ]
)
```

A mutation is a `create`, `update`, or `delete` on one object or relation, and
it carries the key explicitly, so a retry addresses the same row instead of
forking a new one. An `update` in particular re-applies identically.

For text writes, opt into retries only when your primary keys are literal
identifiers that appear verbatim in the text, such as a `customer_id` you supply,
so the extractor has no room to normalise them differently on a second pass. That
is a convention you have to keep, not something the API enforces.

**Scoped writes**, which xmemory is adding in the near future, will bind a text
write to a known record and guarantee a stable primary key, closing the gap for
text writes too.

[`examples/setup_memory.py`](./examples/setup_memory.py) shows creating an
instance with a schema.

## Error handling

xmemory errors become `ApplicationError`s with stable `type` strings you can
match in a `RetryPolicy` (`non_retryable_error_types=[...]`). The mapping is
derived from the server's error codes:

| xmemory condition | `type` | Retryable? |
|---|---|---|
| transport error / timeout / HTTP ≥ 500 / 408 | `XmemoryServerError` / `XmemoryUnavailable` | yes |
| `RATE_LIMITED` (429) | `XmemoryRateLimited` | yes — honors `Retry-After` |
| `QUOTA_EXCEEDED` + `daily_quota_exceeded` | `XmemoryDailyQuotaExceeded` | yes (long backoff) |
| `QUOTA_EXCEEDED` + `monthly_quota_exceeded` | `XmemoryMonthlyQuotaExceeded` | no |
| `QUOTA_EXCEEDED` (kind unknown) | `XmemoryQuotaExceeded` | no |
| `UNAUTHORIZED` / `FORBIDDEN` | `XmemoryAuthFailed` | no |
| `NOT_FOUND` | `XmemoryNotFound` | no |
| validation / conflict / schema-evolution rejections | `XmemoryBadRequest` / `XmemorySchemaRejected` | no |
| activities registered without the plugin | `XmemoryNotBound` | no |
| an activity scheduled with neither close timeout | `XmemoryNoDeadline` | no |
| an unrecognized code | `XmemoryUnknown` | yes (never fatal) |

Plus three raised by the durable write loop (`write_durable`), from a polled
`write_status` — all non-retryable:

| durable-write outcome | `type` |
|---|---|
| the queued write reported `failed` | `XmemoryWriteFailed` |
| the queued write id was `not_found` | `XmemoryWriteNotFound` |
| polling exceeded `max_wait` | `XmemoryWriteTimeout` |

A write is refused whole and stores nothing when a record it names leaves out part
of its key, when a record it creates is left without a usable value for a required
field once its declared defaults and the write's changes are applied, or when an
update clears a required field and no later change in the write gives it a value
again or deletes the record. A null, or a blank that is not one of the field's
allowed values, is no value, whether the write gives it or the schema declares it
as the default. A text write may still rename a record it names by other fields
rather than its key, when exactly one stored record matches them and the rename
gives the whole new key. An update may leave a required field out. Only a bulk
update in a text write that would clear a required field is declined on its own
and reported, while the rest of the write goes on.

In Workflow code, a refusal from `await mem.write(...)`, or from a durable write as
it starts, arrives as a `temporalio.exceptions.ActivityError` whose `cause` is an
`ApplicationError` with `type == "XmemoryBadRequest"`: catch `ActivityError` and
read its `cause`. A durable write is refused as it starts for most structured
writes. A refusal at apply comes from the polled status instead: that is where a
text write is refused, and where a structured write is refused when a later change
in it might have settled a clear and did not. `write_durable` then raises
`ApplicationError` with `type == "XmemoryWriteFailed"` directly in the Workflow.
Both are non-retryable, so Temporal does not retry them in this execution: fix the
refused input before sending it again (a text write sent again is extracted again,
and may come out differently). An older self-hosted API that predates these checks
may queue such a write instead of refusing it.

An unrecognized error code stays retryable and never raises — a stricter client
that crashed on a newer server's code would break during rolling deploys.

> **Note.** 402 means `QUOTA_EXCEEDED` only. `TRIAL_ENDED` was removed from the
> xmemory contract when trials were retired end-to-end; do not rely on it.

**When the model provider refuses xmemory's own access** (server release, October 2026). If
the language-model provider behind xmemory rejects the service's credentials, account or
endpoint (the provider's own 401, 402, 403 or 404, or an invalid API key; not the xmemory
402 in the note above), a write now fails with `SERVICE_UNAVAILABLE`, mapped to
`XmemoryServerError` and retryable. It used to fail as a final `INVALID_INPUT`
(`XmemoryBadRequest`) telling you to simplify the schema, which was wrong advice: nothing in
the input can fix it, and the same write succeeds once the service is reconfigured. A sync
write makes one attempt by default, so set `write_retry_policy` (for example `write_retry_policy=RetryPolicy(maximum_attempts=3)`) to ride it out. A
durable write that fails this way still reports `failed` and raises `XmemoryWriteFailed`,
non-retryable, like any other failed write. No client upgrade is needed.

## Auto-capture (opt-in)

```python
from xmemory_temporal import AutoCaptureConfig, XmemoryPlugin

plugin = XmemoryPlugin(
    config,
    auto_capture=AutoCaptureConfig(
        project=lambda activity_name, result: summarize(result),  # return None to skip
        sample_rate=0.25,
    ),
)
```

Off by default. It runs as an **Activity** interceptor (outside the replay
path), requires a `project` function that decides what — if anything — to
remember, samples to bound fan-out, and never fails the wrapped activity if a
capture write errors. Capture is an **enqueue** (`write_async`), and because it
runs inside the wrapped activity it is clamped to whatever that activity has
left of its own deadline — and skipped outright when nothing is left — so it
cannot push the activity past its `start_to_close` and get it retried.

> **Naming caveat.** Auto-capture skips any activity whose name starts with
> `xmemory_` (to avoid capturing its own writes). If you name one of *your* own
> activities `xmemory_...`, it will be silently skipped. It also never captures
> Queries.

## Testing

```bash
uv sync --dev
uv run pytest                 # everything except the live e2e (it self-skips)
uv run ruff check src tests examples
uv run pyright src tests examples
```

The suite runs with no live backend (a fake instance is injected), except a
`live`-marked end-to-end test that needs `XMEM_API_KEY` + `XMEM_INSTANCE_ID`.
See [`TESTING.md`](./TESTING.md) for the full strategy.

## Legal

- Privacy policy: <https://xmemory.ai/privacy-policy.html>
- Terms: <https://xmemory.ai/terms-and-conditions.html>

**MIT licensed** — see [`LICENSE`](./LICENSE). The MIT grant covers only this
integration's own code (a thin client over the xmemory API). The xmemory service
and its underlying technology — the backend, memory engine, schemas,
extraction/reader models, and hosted infrastructure — remain **proprietary to
xmemory Inc.** and are not licensed here; use of the service requires valid
credentials and is governed by the Terms above. These supplemental scope /
proprietary-service / trademark notices live in [`NOTICE`](./NOTICE), kept
separate from `LICENSE` so the package classifies cleanly as MIT.
