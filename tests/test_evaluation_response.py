"""Exercise heartbeat bytes, admission errors, and response cleanup."""

import asyncio
from typing import Any

import pytest
from fastapi import HTTPException
from starlette.responses import StreamingResponse
from starlette.requests import ClientDisconnect
from starlette.types import Message

from benchmark_service.v1_schemas import V1EvalResponse, V1EvalStatus
from benchmark_service.vals.evaluation_response import evaluation_response


def result() -> V1EvalResponse:
    return V1EvalResponse(run_id="run", task_id="task", status=V1EvalStatus.EVALUATED, result={"score": 1})


async def test_validation_error_keeps_http_status() -> None:
    async def evaluate() -> V1EvalResponse:
        raise HTTPException(status_code=413, detail="too large")

    with pytest.raises(HTTPException) as error:
        await evaluation_response(evaluate(), asyncio.Event(), asyncio.Event())
    assert error.value.status_code == 413


async def test_heartbeats_precede_complete_json_and_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("benchmark_service.vals.evaluation_response.HEARTBEAT_INTERVAL_S", 0.001)
    ready, release, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def evaluate() -> V1EvalResponse:
        try:
            ready.set()
            await release.wait()
            return result()
        finally:
            cleaned.set()

    response = await evaluation_response(evaluate(), ready, asyncio.Event())
    assert isinstance(response, StreamingResponse)
    chunks: list[bytes] = []

    async def receive() -> dict[str, Any]:
        await asyncio.Event().wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        if message["type"] == "http.response.body":
            data = message.get("body", b"")
            chunks.append(data)
            if chunks == [b"\n", b"\n"]:
                assert not cleaned.is_set()
                release.set()
            if not message.get("more_body", False):
                assert cleaned.is_set()

    await asyncio.wait_for(response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send), 1)
    assert chunks[:2] == [b"\n", b"\n"]
    assert V1EvalResponse.model_validate_json(b"".join(chunks)) == result()


@pytest.mark.parametrize("fail_at", ["http.response.start", "http.response.body"])
async def test_send_failure_cancels_evaluation_and_waits_for_cleanup(fail_at: str) -> None:
    ready, cleanup_started, release_cleanup = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def evaluate() -> V1EvalResponse:
        try:
            ready.set()
            await asyncio.Event().wait()
            return result()
        finally:
            cleanup_started.set()
            await release_cleanup.wait()

    response = await evaluation_response(evaluate(), ready, asyncio.Event())
    assert isinstance(response, StreamingResponse)

    async def receive() -> dict[str, Any]:
        await asyncio.Event().wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        if message["type"] == fail_at:
            raise OSError("client disconnected")

    serving = asyncio.create_task(response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send))
    try:
        await asyncio.wait_for(cleanup_started.wait(), 1)
        assert not serving.done()
    finally:
        release_cleanup.set()
    with pytest.raises(ClientDisconnect):
        await serving


async def test_cancellation_before_admission_releases_evaluation() -> None:
    started, cleaned = asyncio.Event(), asyncio.Event()

    async def evaluate() -> V1EvalResponse:
        try:
            started.set()
            await asyncio.Event().wait()
            return result()
        finally:
            cleaned.set()

    waiting = asyncio.create_task(evaluation_response(evaluate(), asyncio.Event(), asyncio.Event()))
    await started.wait()
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert cleaned.is_set()


async def test_asgi_disconnect_waits_for_cleanup() -> None:
    ready, disconnected, cleanup_started, release_cleanup = (asyncio.Event() for _ in range(4))

    async def evaluate() -> V1EvalResponse:
        try:
            ready.set()
            await asyncio.Event().wait()
            return result()
        finally:
            cleanup_started.set()
            await release_cleanup.wait()

    response = await evaluation_response(evaluate(), ready, asyncio.Event())
    assert isinstance(response, StreamingResponse)

    async def receive() -> Message:
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        if message["type"] == "http.response.body":
            disconnected.set()

    serving = asyncio.create_task(response({"type": "http", "asgi": {"spec_version": "2.3"}}, receive, send))
    try:
        await asyncio.wait_for(cleanup_started.wait(), 1)
        assert not serving.done()
    finally:
        release_cleanup.set()
    await asyncio.wait_for(serving, 1)


async def test_cancellation_at_admission_does_not_leave_evaluation_running() -> None:
    ready, cleaned = asyncio.Event(), asyncio.Event()

    async def evaluate() -> V1EvalResponse:
        try:
            ready.set()
            asyncio.get_running_loop().call_soon(waiting.cancel)
            await asyncio.Event().wait()
            return result()
        finally:
            cleaned.set()

    waiting = asyncio.create_task(evaluation_response(evaluate(), ready, asyncio.Event()))
    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert cleaned.is_set()


async def test_failure_between_admission_and_headers_preserves_http_error() -> None:
    ready, release, started = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def evaluate() -> V1EvalResponse:
        ready.set()
        await release.wait()
        raise HTTPException(status_code=409, detail="invalid turn")

    response = await evaluation_response(evaluate(), ready, started)
    assert isinstance(response, StreamingResponse)
    release.set()
    await asyncio.sleep(0)
    messages: list[Message] = []

    async def receive() -> Message:
        await asyncio.Event().wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        messages.append(message)

    with pytest.raises(HTTPException) as error:
        await response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send)
    assert error.value.status_code == 409
    assert messages == []
    assert not started.is_set()
