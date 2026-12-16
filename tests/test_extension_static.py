import json
import re
import subprocess
from pathlib import Path

import pytest

from cwb.config import Settings

REPO_ROOT = Path(__file__).resolve().parent.parent
EXTENSION_DIR = REPO_ROOT / "extension"
CWB_DIR = REPO_ROOT / "cwb"

ALLOWED_EXTENSION_PERMISSIONS = {"storage", "tabs", "alarms"}
FORBIDDEN_EXTENSION_PERMISSIONS = {
    "cookies",
    "webRequest",
    "webRequestBlocking",
    "declarativeNetRequest",
    "proxy",
    "debugger",
    "<all_urls>",
}

# Patterns that must NEVER appear in cwb/ or extension/ (anti-bot bypass / cookie scraping)
FORBIDDEN_CODE_PATTERNS = [
    r"chrome\.cookies",
    r"document\.cookie",
    r"sentinel/chat-requirements",
    r"proofofwork",
    r"__Secure-1PSID",
    r"batchexecute",
    r"turnstile\.solve",
    r"bypass_captcha",
]


def test_extension_manifest_is_valid_mv3_with_minimal_permissions():
    manifest_path = EXTENSION_DIR / "manifest.json"
    assert manifest_path.is_file(), "extension/manifest.json must exist"

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["manifest_version"] == 3
    assert manifest["background"]["service_worker"] == "background.js"
    assert manifest["action"]["default_popup"] == "popup.html"

    permissions = set(manifest.get("permissions", []))
    assert permissions == ALLOWED_EXTENSION_PERMISSIONS
    assert permissions.isdisjoint(FORBIDDEN_EXTENSION_PERMISSIONS)

    host_permissions = set(manifest.get("host_permissions", []))
    assert host_permissions == {"https://chatgpt.com/*", "https://chat.openai.com/*"}

    content_scripts = manifest.get("content_scripts", [])
    assert len(content_scripts) == 1
    assert content_scripts[0]["js"] == ["content.js"]
    assert set(content_scripts[0]["matches"]) == {"https://chatgpt.com/*", "https://chat.openai.com/*"}


@pytest.mark.parametrize("filename", ["background.js", "content.js", "popup.js"])
def test_extension_js_passes_node_syntax_check(filename: str):
    js_path = EXTENSION_DIR / filename
    assert js_path.is_file(), f"extension/{filename} must exist"
    proc = subprocess.run(
        ["node", "--check", str(js_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"node --check failed for {filename}: {proc.stderr}"


def test_extension_required_files_exist():
    for name in ("manifest.json", "background.js", "content.js", "popup.html", "popup.js", "README.md"):
        assert (EXTENSION_DIR / name).is_file(), f"Missing extension/{name}"


def test_env_example_loads_cleanly_into_settings(monkeypatch):
    env_example = REPO_ROOT / ".env.example"
    assert env_example.is_file()

    # Clear potentially interfering env vars so we test .env.example directly
    for key in (
        "HOST", "CWB_HOST", "PORT", "CWB_PORT", "PROVIDER", "CWB_PROVIDER",
        "API_KEY", "CWB_API_KEY", "UPSTREAM_API_KEY", "CWB_UPSTREAM_API_KEY",
        "EXTENSION_TOKEN", "CWB_EXTENSION_TOKEN", "MAX_CONCURRENT", "CWB_MAX_CONCURRENT",
    ):
        monkeypatch.delenv(key, raising=False)

    settings = Settings(_env_file=env_example)
    assert settings.host == "127.0.0.1"
    assert settings.port == 8765
    assert settings.provider == "mock"
    assert settings.max_concurrent == 4
    # Zero hardcoded secrets in .env.example
    assert settings.api_key == ""
    assert settings.upstream_api_key == ""
    assert settings.extension_token == ""
    assert "default" in settings.extension_models


def test_ops_and_docker_files_exist_and_are_safe():
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM python:3.12-slim" in dockerfile
    assert "USER appuser" in dockerfile
    assert "EXPOSE 8765" in dockerfile
    assert "HEALTHCHECK" in dockerfile
    assert "/health" in dockerfile
    assert "os.environ.get('CWB_PORT') or os.environ.get('PORT') or '8765'" in dockerfile
    assert 'CMD ["cwb", "serve"]' in dockerfile
    assert ".cookies" not in dockerfile

    dockerignore = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
    assert ".env" in dockerignore
    assert ".venv" in dockerignore

    compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "restart: unless-stopped" in compose
    assert "healthcheck:" in compose
    assert "/health" in compose
    assert "${PORT:-8765}:8765" in compose
    assert 'CWB_PORT: "8765"' in compose
    assert "${ALLOWED_HOSTS:-localhost,127.0.0.1,cwb}" in compose
    assert ".cookies" not in compose

    bg_js = (EXTENSION_DIR / "background.js").read_text(encoding="utf-8")
    assert "periodInMinutes: 0.5" in bg_js
    assert "periodInMinutes: 0.4" not in bg_js

    content_js = (EXTENSION_DIR / "content.js").read_text(encoding="utf-8")
    assert "else if (jobState.sawGeneration" not in content_js

    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    for keyword in ("/v1/chat/completions", "cwb-mcp", "--provider extension", "--provider openai", "docker compose"):
        assert keyword in readme


def test_zero_forbidden_bypass_or_cookie_patterns_in_codebase():
    files_to_scan = list(CWB_DIR.glob("*.py")) + [
        p for p in EXTENSION_DIR.iterdir() if p.is_file() and p.suffix in {".js", ".json", ".html"}
    ]
    assert files_to_scan, "Expected source files to scan"

    compiled = [re.compile(pattern, re.IGNORECASE) for pattern in FORBIDDEN_CODE_PATTERNS]
    violations: list[str] = []
    for path in files_to_scan:
        content = path.read_text(encoding="utf-8")
        for regex in compiled:
            if regex.search(content):
                violations.append(f"{path.relative_to(REPO_ROOT)} matched {regex.pattern}")

    assert not violations, f"Forbidden safety patterns detected: {violations}"
