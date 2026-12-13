import asyncio
import os
import socket
import subprocess
import sys
import time

import httpx
import pytest

pytest.importorskip("mcp")
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from cwb.mcp_server import create_server


@pytest.fixture
def manual_api():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    server = subprocess.Popen(
        [sys.executable, "-m", "cwb.cli", "serve", "--provider", "manual", "--port", str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        with httpx.Client(base_url=origin, trust_env=False, timeout=2) as client:
            for _ in range(50):
                try:
                    client.get("/doctor").raise_for_status()
                    break
                except httpx.ConnectError:
                    time.sleep(0.05)
            else:
                pytest.fail("CWB did not start.")
            yield origin
    finally:
        server.terminate()
        server.wait(timeout=5)


def test_mcp_stdio_manual_round_trip(manual_api):
    async def check():
        process = StdioServerParameters(
            command=sys.executable,
            args=["-m", "cwb.mcp_server"],
            env={**os.environ, "CWB_URL": manual_api},
        )
        async with stdio_client(process) as (read, write), ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            assert {tool.name for tool in tools.tools} == {
                "doctor", "new_session", "list_sessions", "send_prompt", "continue_session",
                "request_status", "request_result", "cancel_request", "manual_handoff",
            }

            async def call(name, **params):
                response = await session.call_tool(name, params)
                assert not response.isError, response.content
                return response.structuredContent

            assert (await call("doctor"))["provider"] == "manual"
            first = (await call("new_session"))["session_id"]
            second = (await call("new_session"))["session_id"]
            left = (await call("send_prompt", session_id=first, prompt="Alpha"))["request_id"]
            right = (await call("send_prompt", session_id=second, prompt="Beta"))["request_id"]
            assert (await call("manual_handoff", request_id=left))["prompt"] == "Alpha"
            assert (await call("manual_handoff", request_id=right))["prompt"] == "Beta"
            early = await session.call_tool("request_result", {"request_id": left})
            assert early.isError
            assert "409" in early.content[0].text

            async with httpx.AsyncClient(base_url=manual_api, trust_env=False) as client:
                result = await client.post(f"/requests/{left}/handoff", json={"text": "Alpha answer"})
                result.raise_for_status()
                (await client.get(f"/requests/{left}/events")).raise_for_status()

            assert (await call("request_result", request_id=left))["text"] == "Alpha answer"
            assert (await call("request_status", request_id=right))["status"] == "running"
            follow = await call("continue_session", session_id=first, prompt="Follow up")
            assert (await call("manual_handoff", request_id=follow["request_id"]))["chat"] == "continue"
            assert (await call("cancel_request", request_id=right))["status"] == "cancelled"

    async def run():
        async with asyncio.timeout(15):
            await check()

    asyncio.run(run())


def test_mcp_rejects_nonlocal_api():
    with pytest.raises(ValueError, match="local HTTP"):
        create_server("https://example.org")
