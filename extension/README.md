# ChatGPT Worker Bridge — Chrome Extension (Manifest V3)

This Manifest V3 extension connects an already-logged-in local Chrome tab (`https://chatgpt.com` or `https://chat.openai.com`) to your local `chatgpt-worker-bridge` server (`cwb serve --provider extension`) over WebSocket (`ws://127.0.0.1:8765/ws/extension`).

## Safety & Privacy Design

- **Minimal permissions**: only `storage`, `tabs`, and `alarms`. No `cookies`, no `webRequest`, no network interception.
- **No anti-bot bypass**: if ChatGPT shows a login wall or CAPTCHA/Cloudflare Turnstile challenge, the extension passively detects it, pauses, sets the badge to `AUTH` or `CHK`, and reports `auth_required` / `challenge_detected` to the bridge (HTTP `503`) so you can handle it manually in your browser tab.

## Installation (Load Unpacked)

1. Start the bridge server with the extension provider:
   ```bash
   CWB_EXTENSION_TOKEN=my-local-secret cwb serve --provider extension
   ```
2. Open Chrome (or Edge/Brave) and navigate to `chrome://extensions`.
3. Enable **Developer mode** (top-right toggle).
4. Click **Load unpacked** and select this `extension/` directory.
5. Open `https://chatgpt.com` in a normal tab and sign in to your account.
6. Click the **ChatGPT Worker Bridge** extension icon in the toolbar:
   - **Bridge WebSocket URL**: `ws://127.0.0.1:8765/ws/extension`
   - **Extension Token**: enter the same value as `CWB_EXTENSION_TOKEN` (leave blank only if you started the bridge without a token)
   - Click **Connect**.

## Badge Legend

| Badge | Color | Meaning |
|-------|-------|---------|
| `ON` | Green | Connected to bridge and ChatGPT tab is ready |
| `BUSY` | Blue | Actively streaming a prompt response |
| `AUTH` | Red | Login required — sign in manually in your ChatGPT tab |
| `CHK` | Red | Anti-bot challenge detected — complete it manually in your ChatGPT tab |
| `OFF` | Gray | Disconnected from bridge |

## Troubleshooting

- **Unauthorized (4401)**: Ensure the token in the extension popup matches `CWB_EXTENSION_TOKEN` (or `EXTENSION_TOKEN`) on the server.
- **4404 error**: The server was not started with `--provider extension` (or `CWB_PROVIDER=extension`).
- **`dom_error` / composer not found**: Refresh the `https://chatgpt.com` tab so `content.js` re-attaches, or update the `SELECTORS` object at the top of `extension/content.js` if ChatGPT updated its DOM attributes.
- **Service worker idle**: `background.js` uses `chrome.alarms` keepalive and exponential backoff reconnect (1s–30s) automatically.
