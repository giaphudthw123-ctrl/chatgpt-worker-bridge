import argparse
import base64
import json
import os
import sys
from pathlib import Path
from urllib.parse import quote

import httpx
import uvicorn

from .api import MAX_FILE_BYTES, MAX_FILES, create_app
from .bridge import TERMINAL
from .config import load_settings
from .extension_provider import ExtensionWebSocketProvider
from .logging_config import configure_logging
from .manual import ManualProvider
from .openai_provider import OpenAIUpstreamProvider

DEFAULT_URL = "http://127.0.0.1:8765"


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="cwb")
    root.add_argument("--url", default=os.environ.get("CWB_URL", DEFAULT_URL))
    commands = root.add_subparsers(dest="command", required=True)

    serve = commands.add_parser("serve", help="Start the local API.")
    serve.add_argument("--provider", choices=("mock", "manual", "openai", "extension"), default=None)
    serve.add_argument("--host", default=None)
    serve.add_argument("--port", type=int, default=None)
    serve.add_argument("--max-concurrent", type=int, default=None)
    serve.add_argument("--env-file", type=Path, default=None)

    commands.add_parser("new", help="Create an independent session.")
    commands.add_parser("list", help="List sessions and request IDs.")
    commands.add_parser("doctor", help="Check the API and provider capabilities.")

    for command in ("send", "continue"):
        action = commands.add_parser(command, help="Submit a prompt to a session.")
        action.add_argument("session_id")
        action.add_argument("--prompt", required=True, help="Use - to read the prompt from stdin.")
        context = action.add_mutually_exclusive_group()
        context.add_argument("--context", default="")
        context.add_argument("--context-file", type=Path)
        action.add_argument("--file", type=Path, action="append", default=[])
        action.add_argument("--model", default="default")
        action.add_argument("--timeout", type=float, default=120)
        action.add_argument("--stream", action="store_true", help="Print SSE events as NDJSON.")

    for command in ("status", "result", "cancel", "download"):
        action = commands.add_parser(command)
        action.add_argument("request_id")
        if command == "result":
            action.add_argument("--stream", action="store_true", help="Print SSE events as NDJSON.")
            action.add_argument("--after", type=int, help="Resume streaming after this event ID.")
        if command == "download":
            action.add_argument("artifact_id")
            action.add_argument("--output", type=Path, required=True, help="Create this file.")
    handoff = commands.add_parser("handoff", help="Read the prompt and inputs for a manual request.")
    handoff.add_argument("request_id")
    mode = handoff.add_mutually_exclusive_group()
    mode.add_argument("--file-index", type=int)
    mode.add_argument("--prompt-only", action="store_true", help="Print plain text for pasting into ChatGPT.")
    handoff.add_argument("--output", type=Path)

    complete = commands.add_parser("complete", help="Import a response from ChatGPT App/Web.")
    complete.add_argument("request_id")
    answer = complete.add_mutually_exclusive_group()
    answer.add_argument("--text", help="Use - to read the answer from stdin.")
    answer.add_argument("--text-file", type=Path)
    complete.add_argument("--file", type=Path, action="append", default=[])
    return root


def print_json(value: object) -> None:
    print(json.dumps(value, ensure_ascii=False), flush=True)


def upload(path: Path) -> dict:
    with path.open("rb") as source:
        data = source.read(MAX_FILE_BYTES + 1)
    if len(data) > MAX_FILE_BYTES:
        raise ValueError(f"{path.name} exceeds the 2 MiB file limit.")
    return {"name": path.name, "data": base64.b64encode(data).decode("ascii")}


def download(client: httpx.Client, path: str, output: Path) -> int:
    response = client.get(path).raise_for_status()
    with output.open("xb") as destination:
        destination.write(response.content)
    print_json({"path": str(output), "size": len(response.content)})
    return 0


def stream(client: httpx.Client, request_id: str, after: int = 0) -> int:
    headers = {"Accept": "text/event-stream", "Last-Event-ID": str(after)}
    fields: dict[str, str] = {}
    path = f"requests/{quote(request_id, safe='')}/events"
    with client.stream("GET", path, headers=headers, timeout=httpx.Timeout(30, connect=5)) as response:
        if response.is_error:
            response.read()
            response.raise_for_status()
        for line in response.iter_lines():
            if not line:
                if "data" in fields:
                    data = json.loads(fields["data"])
                    print_json({"id": int(fields["id"]), "event": fields["event"], **data})
                    if fields["event"] == "status" and data["status"] in TERMINAL:
                        return int(data["status"] != "completed")
                fields.clear()
            elif ":" in line and not line.startswith(":"):
                key, value = line.split(":", 1)
                fields[key] = value.removeprefix(" ")
    status = client.get(f"requests/{quote(request_id, safe='')}").raise_for_status().json()["status"]
    if status not in TERMINAL:
        raise ValueError("The event stream ended before completion. Resume with result --stream --after.")
    return int(status != "completed")


def run(client: httpx.Client, args: argparse.Namespace) -> int:
    command = args.command
    if command in {"new", "list", "doctor"}:
        if command == "new":
            response = client.post("sessions")
        else:
            response = client.get("sessions" if command == "list" else "doctor")
    elif command in {"send", "continue"}:
        if len(args.file) > MAX_FILES:
            raise ValueError(f"Use at most {MAX_FILES} files per request.")
        session = quote(args.session_id, safe="")
        prompt = sys.stdin.read() if args.prompt == "-" else args.prompt
        context = args.context_file.read_text(encoding="utf-8") if args.context_file else args.context
        response = client.post(f"sessions/{session}/{command}", json={
            "prompt": prompt,
            "context": context,
            "files": [upload(path) for path in args.file],
            "model": args.model,
            "timeout": args.timeout,
        })
        if args.stream:
            job = response.raise_for_status().json()
            print_json(job)
            return stream(client, job["request_id"])
    else:
        path = f"requests/{quote(args.request_id, safe='')}"
        if command == "result" and args.stream:
            return stream(client, args.request_id, args.after or 0)
        if command == "result" and args.after is not None:
            raise ValueError("--after requires --stream.")
        if command == "download":
            artifact_id = quote(args.artifact_id, safe="")
            return download(client, f"{path}/artifacts/{artifact_id}", args.output)
        if command == "handoff":
            if (args.file_index is None) != (args.output is None):
                raise ValueError("--file-index and --output must be used together.")
            if args.file_index is not None:
                return download(client, f"{path}/handoff/files/{args.file_index}", args.output)
            response = client.get(f"{path}/handoff")
            if args.prompt_only:
                print(response.raise_for_status().json()["prompt"])
                return 0
        elif command == "complete":
            if len(args.file) > MAX_FILES:
                raise ValueError(f"Use at most {MAX_FILES} files per request.")
            text = sys.stdin.read() if args.text == "-" else (args.text or "")
            if args.text_file is not None:
                text = args.text_file.read_text(encoding="utf-8")
            response = client.post(f"{path}/handoff", json={
                "text": text,
                "files": [upload(file) for file in args.file],
            })
        elif command == "cancel":
            response = client.post(f"{path}/cancel")
        else:
            response = client.get(f"{path}/result" if command == "result" else path)
    data = response.raise_for_status().json()
    print_json(data)
    return int(command == "result" and data["status"] != "completed")


def main() -> int:
    args = parser().parse_args()
    if args.command == "serve":
        try:
            settings = load_settings(args.env_file)
        except Exception as exc:
            print(f"cwb: invalid configuration: {exc}", file=sys.stderr)
            return 2

        provider_name = (args.provider or settings.provider or "mock").strip().lower()
        host = args.host if args.host is not None else settings.host
        port = args.port if args.port is not None else settings.port
        max_concurrent = args.max_concurrent if args.max_concurrent is not None else settings.max_concurrent

        if not 1 <= port <= 65535 or max_concurrent < 1:
            print("cwb: use a valid port and a positive concurrency limit.", file=sys.stderr)
            return 2

        configure_logging(settings.log_level, settings.effective_log_format)

        if provider_name == "manual":
            provider = ManualProvider()
        elif provider_name == "openai":
            provider = OpenAIUpstreamProvider.from_settings(settings)
        elif provider_name == "extension":
            provider = ExtensionWebSocketProvider.from_settings(settings)
        elif provider_name == "mock":
            provider = None
        else:
            print(f"cwb: unknown provider {provider_name!r}.", file=sys.stderr)
            return 2

        app = create_app(provider=provider, max_concurrent=max_concurrent, settings=settings)
        uvicorn.run(app, host=host, port=port)
        return 0

    try:
        with httpx.Client(base_url=args.url, timeout=10, trust_env=False) as client:
            return run(client, args)
    except httpx.HTTPStatusError as exc:
        response = exc.response
        try:
            detail = response.json().get("detail", response.reason_phrase)
        except (ValueError, AttributeError):
            detail = response.reason_phrase
        retry_after = response.headers.get("Retry-After")
        retry_hint = f" Retry-After: {retry_after}." if retry_after is not None else ""
        print(f"cwb: HTTP {response.status_code}: {detail}.{retry_hint}", file=sys.stderr)
    except (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError) as exc:
        print(f"cwb: {exc}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
