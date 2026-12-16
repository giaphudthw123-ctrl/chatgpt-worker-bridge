import os
from typing import Any
from uuid import UUID

import httpx

from .cli import DEFAULT_URL


def create_server(base_url: str):
    from mcp.server.fastmcp import FastMCP
    from mcp.server.fastmcp.exceptions import ToolError

    url = httpx.URL(base_url)
    if (
        url.scheme != "http"
        or url.host not in {"127.0.0.1", "localhost"}
        or url.path != "/"
        or url.userinfo
        or url.query
        or url.fragment
    ):
        raise ValueError("CWB_URL must be a local HTTP origin such as http://127.0.0.1:8765.")

    server = FastMCP(
        "chatgpt-worker-bridge",
        instructions=(
            "Check doctor before using CWB. A mock provider only returns simulated results. "
            "A manual provider requires the user to send the handoff in ChatGPT App/Web and import the answer. "
            "Create a distinct session for each independent task and track requests by ID. "
            "Use the CWB CLI for file transfer."
        ),
    )

    api_key = os.environ.get("CWB_API_KEY") or os.environ.get("API_KEY") or ""
    default_headers = {"Authorization": f"Bearer {api_key}"} if api_key else None

    async def request(method: str, path: str, body: dict | None = None):
        try:
            async with httpx.AsyncClient(
                base_url=url, trust_env=False, timeout=10, headers=default_headers
            ) as client:
                response = await client.request(method, path, json=body)
                response.raise_for_status()
                return response.json()
        except httpx.HTTPStatusError as exc:
            response = exc.response
            try:
                detail = response.json().get("detail", response.reason_phrase)
            except (ValueError, AttributeError):
                detail = response.reason_phrase
            retry_after = response.headers.get("Retry-After")
            retry = f" Retry-After: {retry_after}." if retry_after else ""
            raise ToolError(f"CWB HTTP {response.status_code}: {detail}.{retry}") from exc
        except httpx.RequestError as exc:
            raise ToolError("CWB API is unavailable. Check that cwb serve is running at CWB_URL.") from exc
        except ValueError as exc:
            raise ToolError("CWB API returned an invalid JSON response.") from exc

    @server.tool()
    async def doctor() -> dict[str, Any]:
        """Check the local CWB provider, models, file support and concurrency limit."""
        return await request("GET", "/doctor")

    @server.tool()
    async def new_session() -> dict[str, Any]:
        """Create an independent CWB session and return its session ID."""
        return await request("POST", "/sessions")

    @server.tool()
    async def list_sessions() -> list[dict[str, Any]]:
        """List CWB sessions and their request IDs."""
        return await request("GET", "/sessions")

    @server.tool()
    async def send_prompt(
        session_id: UUID, prompt: str, context: str = "", model: str = "default",
        timeout: float = 120,
    ) -> dict[str, Any]:
        """Submit a prompt asynchronously and return its request ID."""
        return await request("POST", f"/sessions/{session_id.hex}/send", {
            "prompt": prompt, "context": context, "model": model, "timeout": timeout,
        })

    @server.tool()
    async def continue_session(
        session_id: UUID, prompt: str, context: str = "", model: str = "default",
        timeout: float = 120,
    ) -> dict[str, Any]:
        """Submit a follow-up to a session with a completed turn."""
        return await request("POST", f"/sessions/{session_id.hex}/continue", {
            "prompt": prompt, "context": context, "model": model, "timeout": timeout,
        })

    @server.tool()
    async def request_status(request_id: UUID) -> dict[str, Any]:
        """Read the state of a submitted request without waiting."""
        return await request("GET", f"/requests/{request_id.hex}")

    @server.tool()
    async def request_result(request_id: UUID) -> dict[str, Any]:
        """Read a finished request's answer, error and artifact IDs."""
        return await request("GET", f"/requests/{request_id.hex}/result")

    @server.tool()
    async def cancel_request(request_id: UUID) -> dict[str, Any]:
        """Cancel the local request. With the manual provider, stop ChatGPT separately in the UI."""
        return await request("POST", f"/requests/{request_id.hex}/cancel")

    @server.tool()
    async def manual_handoff(request_id: UUID) -> dict[str, Any]:
        """Read the prompt and attachment list for a pending manual ChatGPT handoff."""
        return await request("GET", f"/requests/{request_id.hex}/handoff")

    return server


def main() -> None:
    try:
        server = create_server(os.environ.get("CWB_URL") or DEFAULT_URL)
    except ImportError as exc:
        raise SystemExit("Install CWB with its MCP extra: pip install '.[mcp]'") from exc
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    server.run(transport="stdio")


if __name__ == "__main__":
    main()
