# ChatGPT Worker Bridge (`cwb`)

**Bilingual Guide (Tiếng Việt / English)**

`chatgpt-worker-bridge` là một cầu nối bất đồng bộ (Python 3.12 / FastAPI) vừa cung cấp **OpenAI-compatible REST API** (`/v1/models`, `/v1/chat/completions` hỗ trợ SSE streaming & non-stream, `/health`, `/v1/status`), vừa giữ nguyên **Native CWB API**, **CLI (`cwb`)** và **MCP Server (`cwb-mcp`)** cho Antigravity / Codex.

`chatgpt-worker-bridge` is a local asynchronous bridge (Python 3.12 / FastAPI) providing an **OpenAI-compatible REST API** alongside the native CWB session/job API, CLI (`cwb`), and stdio MCP server (`cwb-mcp`).

---

## Kiến trúc / Architecture

```text
OpenAI Clients (Python SDK, curl, IDEs, Antigravity)
  │  POST /v1/chat/completions (SSE stream & JSON)
  │  GET  /v1/models, /v1/models/{id}, /v1/status, /status, /health
  ▼
Middleware (X-Request-ID, Structured Logging, Optional Bearer Auth, Rate Limiter, CORS)
  │
Native CWB API (/doctor, /sessions/*, /requests/*, /events, /handoff, /artifacts) ◄── CLI & MCP (cwb-mcp)
  │
cwb.bridge.Bridge (Sessions, Jobs, Concurrency, Timeouts, Cancellation, Ephemeral Cleanup)
  │
  ├── mock       (--provider mock)      MockProvider — kiểm thử nhanh / local testing
  ├── manual     (--provider manual)    ManualProvider — bàn giao thủ công qua ChatGPT App/Web
  ├── openai     (--provider openai)    OpenAIUpstreamProvider — chuyển tiếp tới bất kỳ OpenAI-compatible API nào
  └── extension  (--provider extension) ExtensionWebSocketProvider ◄── WS /ws/extension ──► Chrome Extension MV3
```

---

## Quickstart (3 bước / 3 Steps)

### Cách 1: Chạy trực tiếp trên máy (Local Python 3.12+)

```bash
# 1. Cài đặt trong virtualenv
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[mcp,test]"

# 2. Tạo file cấu hình từ mẫu
cp .env.example .env

# 3. Khởi động server (mặc định http://127.0.0.1:8765)
cwb serve --provider mock
```

### Cách 2: Chạy bằng Docker Compose

```bash
cp .env.example .env
# Chỉnh PROVIDER=openai + UPSTREAM_API_KEY (hoặc PROVIDER=extension + EXTENSION_TOKEN) trong .env
docker compose up -d --build
curl http://127.0.0.1:8765/health
```

Tài liệu OpenAPI tương tác có tại: `http://127.0.0.1:8765/docs`.

---

## Ví dụ gọi OpenAI-Compatible API (`curl` & Python SDK)

### 1. `curl` (Non-stream & SSE Stream)

```bash
# Kiểm tra danh sách model
curl http://127.0.0.1:8765/v1/models

# Gọi không stream
curl http://127.0.0.1:8765/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "default",
    "messages": [{"role": "user", "content": "Xin chào từ ChatGPT Worker Bridge!"}]
  }'

# Gọi SSE streaming
curl -N http://127.0.0.1:8765/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "default",
    "stream": true,
    "stream_options": {"include_usage": true},
    "messages": [{"role": "user", "content": "Viết 1 câu thơ ngắn"}]
  }'
```

*(Nếu đã bật `API_KEY` trong `.env`, thêm `-H "Authorization: Bearer <API_KEY>"`.)*

### 2. Python OpenAI SDK

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:8765/v1",
    api_key="not-needed",  # hoặc giá trị API_KEY trong .env
)

resp = client.chat.completions.create(
    model="default",
    messages=[{"role": "user", "content": "Summarize FastAPI in one sentence."}],
)
print(resp.choices[0].message.content)

# Streaming
with client.chat.completions.create(
    model="default",
    messages=[{"role": "user", "content": "Count from 1 to 3."}],
    stream=True,
) as stream:
    for chunk in stream:
        delta = chunk.choices[0].delta.content
        if delta:
            print(delta, end="", flush=True)
```

---

## 4 Providers được hỗ trợ / Supported Providers

| Provider | Lệnh khởi động | Mục đích |
|---|---|---|
| `mock` | `cwb serve --provider mock` | Trả về dữ liệu mô phỏng + file artifact để test cục bộ. |
| `manual` | `cwb serve --provider manual` | Bàn giao prompt/file thủ công sang ChatGPT App/Web qua `cwb handoff` và `cwb complete`. |
| `openai` | `cwb serve --provider openai` | Chuyển tiếp tới bất kỳ endpoint tương thích OpenAI nào (`UPSTREAM_BASE_URL` — OpenAI, OpenRouter, Ollama, vLLM, LiteLLM) với SSE streaming & retry backoff. |
| `extension` | `cwb serve --provider extension` | Nhận kết nối WebSocket (`WS /ws/extension`) từ Chrome Extension MV3 (`extension/`) chạy trong tab `chatgpt.com` bạn đã đăng nhập sẵn. |

---

## Cài đặt Chrome Extension (MV3) — `--provider extension`

Chi tiết đầy đủ xem tại [`extension/README.md`](extension/README.md). Tóm tắt nhanh:

1. Khởi động bridge với provider `extension` và token bảo vệ:
   ```bash
   EXTENSION_TOKEN=my-local-secret cwb serve --provider extension
   ```
2. Mở Chrome tại `chrome://extensions`, bật **Developer mode**, chọn **Load unpacked** và trỏ tới thư mục `extension/`.
3. Mở một tab `https://chatgpt.com` và đăng nhập bình thường.
4. Mở popup của **ChatGPT Worker Bridge**, nhập URL `ws://127.0.0.1:8765/ws/extension` và token `my-local-secret`, rồi bấm **Connect**.
5. Khi badge hiện màu xanh **`ON`**, bạn có thể gọi `/v1/chat/completions`, CLI `cwb`, hoặc MCP `cwb-mcp` như bình thường.

---

## Tích hợp Antigravity / Codex MCP (`cwb-mcp`)

`cwb-mcp` cung cấp 9 MCP tools qua stdio (`doctor`, `new_session`, `list_sessions`, `send_prompt`, `continue_session`, `request_status`, `request_result`, `cancel_request`, `manual_handoff`) và chỉ kết nối tới API loopback (`127.0.0.1` / `localhost`):

```bash
pip install -e ".[mcp]"
# Khởi động server ở terminal riêng (mock / manual / openai / extension)
cwb serve --provider extension

# Đăng ký MCP server theo đường dẫn tuyệt đối
codex mcp add cwb -- /path/to/.venv/bin/cwb-mcp
```

Nếu server bật `API_KEY`, truyền biến môi trường `CWB_API_KEY` cho tiến trình `cwb-mcp`.

---

## Bảng biến môi trường (`.env` Reference)

Thứ tự ưu tiên: **OS env > `.env` > giá trị mặc định**. Hỗ trợ cả tên ngắn và tiền tố `CWB_` (ví dụ `PORT` hoặc `CWB_PORT`).

| Biến / Variable | Mặc định / Default | Mô tả / Description |
|---|---|---|
| `HOST` | `127.0.0.1` | Địa chỉ lắng nghe (`0.0.0.0` trong Docker) |
| `PORT` | `8765` | Cổng HTTP/WebSocket (`1..65535`) |
| `PROVIDER` | `mock` | `mock` \| `manual` \| `openai` \| `extension` |
| `MAX_CONCURRENT` | `4` | Số request chạy song song tối đa (`>= 1`) |
| `APP_ENV` | `development` | `production` (JSON logs) hoặc `development` (text logs) |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `LOG_FORMAT` | `""` | Ép `json` hoặc `text` (rỗng = tự chọn theo `APP_ENV`) |
| `ALLOWED_HOSTS` | `localhost,127.0.0.1` | Danh sách `Host` header hợp lệ |
| `CORS_ORIGINS` | `""` | Danh sách CORS origins (rỗng = chặn cross-origin mặc định) |
| `API_KEY` | `""` | Bearer token tùy chọn cho `/v1/*` (so sánh constant-time) |
| `AUTH_ALL_ENDPOINTS` | `false` | Nếu `true`, yêu cầu `API_KEY` cho cả native CWB endpoints |
| `RATE_LIMIT_ENABLED` | `false` | Bật/tắt giới hạn tốc độ theo IP |
| `RATE_LIMIT_WINDOW_MS` | `60000` | Cửa sổ thời gian rate-limit (ms) |
| `RATE_LIMIT_MAX_REQUESTS` | `30` | Số request tối đa trong mỗi cửa sổ |
| `UPSTREAM_BASE_URL` | `https://api.openai.com/v1` | Base URL cho `--provider openai` |
| `UPSTREAM_API_KEY` | `""` | API key cho `--provider openai` |
| `UPSTREAM_DEFAULT_MODEL` | `gpt-4o-mini` | Model mặc định khi gửi `model="default"` |
| `UPSTREAM_MODELS` | `""` | Danh sách model quảng bá thêm (phân tách dấu phẩy) |
| `UPSTREAM_MODEL_MAP` | `""` | Ánh xạ alias (`default=gpt-4o-mini,fast=gpt-4o-mini`) |
| `UPSTREAM_TIMEOUT_SECONDS` | `120` | Timeout cho mỗi request upstream (giây) |
| `UPSTREAM_MAX_RETRIES` | `3` | Số lần thử lại lỗi tạm thời trước token đầu tiên |
| `UPSTREAM_RETRY_BASE_SECONDS` | `0.5` | Thời gian chờ nền exponential backoff (giây) |
| `UPSTREAM_ALLOW_ANY_MODEL` | `true` | Cho phép chuyển tiếp bất kỳ tên model nào tới upstream |
| `EXTENSION_TOKEN` | `""` | Token xác thực WebSocket `/ws/extension` |
| `EXTENSION_HEARTBEAT_INTERVAL_S` | `20` | Chu kỳ gửi `ping` heartbeat (giây) |
| `EXTENSION_HEARTBEAT_TIMEOUT_S` | `10` | Thời gian chờ `pong` trước khi đóng worker (giây) |
| `EXTENSION_QUEUE_TIMEOUT_S` | `30` | Thời gian chờ worker rảnh tối đa (giây) |
| `EXTENSION_MODELS` | `default,gpt-4o,gpt-4o-mini,o3-mini` | Danh sách model mặc định cho provider `extension` |

---

## An toàn & Tuân thủ / Safety & Compliance

- **Không vượt anti-bot (Zero anti-bot bypass)**: Dự án **KHÔNG** chứa mã giải hay vượt CAPTCHA, Cloudflare Turnstile, OpenAI Sentinel proof-of-work hay bất kỳ cơ chế chống bot nào.
- **Không thu thập cookie cá nhân (Zero cookie scraping)**: Không đọc, trích xuất hay lưu cookie trình duyệt. Chrome Extension chỉ xin quyền tối thiểu (`storage`, `tabs`, `alarms`), không xin `cookies` hay `webRequest`.
- **Tạm dừng để người dùng tự xử lý (Human-in-the-loop pause)**: Khi tab ChatGPT yêu cầu đăng nhập hoặc hiện thử thách anti-bot, extension chỉ phát hiện thụ động, tạm dừng và báo lỗi `auth_required` / `challenge_detected` (HTTP `503` + `Retry-After`) để người dùng tự hoàn tất trực tiếp trên trình duyệt.

---

## Kiểm thử / Testing

```bash
.venv/bin/pytest -v
.venv/bin/python -m py_compile cwb/*.py tests/*.py
node --check extension/background.js extension/content.js extension/popup.js
```
