"""Keep admitted HTTP evaluations connected while preserving the JSON response."""

import asyncio
from collections.abc import AsyncIterator, Coroutine
from typing import Any

import anyio
from starlette.responses import StreamingResponse
from starlette.types import Message, Receive, Scope, Send

from benchmark_service.v1_schemas import V1EvalResponse

HEARTBEAT_INTERVAL_S = 30.0


async def _finish_task(task: asyncio.Task[V1EvalResponse]) -> None:
    with anyio.CancelScope(shield=True):
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


class _EvaluationResponse(StreamingResponse):
    def __init__(self, task: asyncio.Task[V1EvalResponse], started: asyncio.Event) -> None:
        self.task = task
        self.started = started
        super().__init__(self._body(), media_type="application/json")

    async def _body(self) -> AsyncIterator[bytes]:
        # JSON permits whitespace before its value. Send it immediately, then
        # periodically, without changing the final response schema.
        while not self.task.done():
            yield b"\n"
            await asyncio.wait({self.task}, timeout=HEARTBEAT_INTERVAL_S)
        yield (await self.task).model_dump_json().encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async def start_response(message: Message) -> None:
            if message["type"] == "http.response.start":
                # A task can fail between admission and the response starting.
                # Preserve its HTTP error while headers can still be changed.
                if self.task.done():
                    await self.task
                self.started.set()
            await send(message)

        try:
            await super().__call__(scope, receive, start_response)
        finally:
            # Also covers a failed header send, before _body starts iterating.
            await _finish_task(self.task)


async def evaluation_response(
    evaluate: Coroutine[Any, Any, V1EvalResponse], ready: asyncio.Event, started: asyncio.Event
) -> V1EvalResponse | StreamingResponse:
    """Wait for validation and admission before starting a heartbeat response."""
    task = asyncio.create_task(evaluate)
    admitted = asyncio.create_task(ready.wait())
    try:
        await asyncio.wait({task, admitted}, return_when=asyncio.FIRST_COMPLETED)
        admitted.cancel()
        await asyncio.gather(admitted, return_exceptions=True)
        if task.done():
            return await task
        # No await after ownership transfers to the response.
        return _EvaluationResponse(task, started)
    except BaseException:
        with anyio.CancelScope(shield=True):
            admitted.cancel()
            await asyncio.gather(admitted, return_exceptions=True)
        await _finish_task(task)
        raise
