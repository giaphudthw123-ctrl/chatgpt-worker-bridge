"use strict";

const DEFAULT_CONFIG = {
  wsUrl: "ws://127.0.0.1:8765/ws/extension",
  token: "",
  autoConnect: true,
};

const KEEPALIVE_ALARM = "cwb-keepalive";
const MIN_RECONNECT_MS = 1000;
const MAX_RECONNECT_MS = 30000;
const CHATGPT_URL_PATTERNS = ["https://chatgpt.com/*", "https://chat.openai.com/*"];
const EXTENSION_VERSION = chrome.runtime.getManifest().version || "0.2.0";

const state = {
  config: { ...DEFAULT_CONFIG },
  workerId: "",
  connectionState: "disconnected", // disconnected | connecting | connected
  pageState: "ready", // ready | auth_required | challenge_detected
  stateDetail: "",
  activeRequestId: null,
  activeTabId: null,
  tabUrl: "",
  lastError: "",
  reconnectDelayMs: MIN_RECONNECT_MS,
  reconnectTimer: null,
  manualDisconnect: false,
  ws: null,
};

function generateWorkerId() {
  const bytes = new Uint8Array(6);
  crypto.getRandomValues(bytes);
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return `chrome-${hex}`;
}

async function loadState() {
  const stored = await chrome.storage.local.get(["wsUrl", "token", "autoConnect", "workerId"]);
  state.config = {
    wsUrl: typeof stored.wsUrl === "string" && stored.wsUrl.trim() ? stored.wsUrl.trim() : DEFAULT_CONFIG.wsUrl,
    token: typeof stored.token === "string" ? stored.token.trim() : DEFAULT_CONFIG.token,
    autoConnect: typeof stored.autoConnect === "boolean" ? stored.autoConnect : DEFAULT_CONFIG.autoConnect,
  };
  if (typeof stored.workerId === "string" && stored.workerId.trim()) {
    state.workerId = stored.workerId.trim();
  } else {
    state.workerId = generateWorkerId();
    await chrome.storage.local.set({ workerId: state.workerId });
  }
}

function updateBadge() {
  let text = "OFF";
  let color = "#6b7280";

  if (state.connectionState === "connected") {
    if (state.pageState === "auth_required") {
      text = "AUTH";
      color = "#dc2626";
    } else if (state.pageState === "challenge_detected") {
      text = "CHK";
      color = "#dc2626";
    } else if (state.activeRequestId) {
      text = "BUSY";
      color = "#2563eb";
    } else {
      text = "ON";
      color = "#16a34a";
    }
  } else if (state.connectionState === "connecting") {
    text = "...";
    color = "#d97706";
  }

  chrome.action.setBadgeText({ text });
  chrome.action.setBadgeBackgroundColor({ color });
}

function buildSocketUrl(baseUrl, token) {
  const url = new URL(baseUrl);
  if (url.protocol !== "ws:" && url.protocol !== "wss:") {
    throw new Error(`Unsupported WebSocket protocol "${url.protocol}" (expected ws: or wss:)`);
  }
  if (url.pathname.length > 1 && url.pathname.endsWith("/")) {
    url.pathname = url.pathname.replace(/\/+$/, "") || "/";
  }
  if (token) {
    url.searchParams.set("token", token);
  }
  return url.toString();
}

function sendWs(payload) {
  if (!state.ws || state.ws.readyState !== WebSocket.OPEN) {
    return false;
  }
  try {
    state.ws.send(JSON.stringify(payload));
    return true;
  } catch (err) {
    state.lastError = String(err);
    return false;
  }
}

async function findChatGPTTab() {
  const tabs = await chrome.tabs.query({ url: CHATGPT_URL_PATTERNS });
  if (!tabs.length) {
    return null;
  }
  const active = tabs.find((t) => t.active) || tabs[0];
  return active;
}

function clearReconnectTimer() {
  if (state.reconnectTimer !== null) {
    clearTimeout(state.reconnectTimer);
    state.reconnectTimer = null;
  }
}

function scheduleReconnect() {
  if (state.manualDisconnect || !state.config.autoConnect) {
    return;
  }
  clearReconnectTimer();
  const delay = state.reconnectDelayMs;
  state.reconnectDelayMs = Math.min(MAX_RECONNECT_MS, state.reconnectDelayMs * 2);
  state.reconnectTimer = setTimeout(() => {
    state.reconnectTimer = null;
    connectWebSocket();
  }, delay);
}

async function sendHello() {
  const tab = await findChatGPTTab();
  state.tabUrl = tab && tab.url ? tab.url : "";
  sendWs({
    type: "hello",
    worker_id: state.workerId,
    extension_version: EXTENSION_VERSION,
    tab_url: state.tabUrl,
    models: ["default", "gpt-4o", "gpt-4o-mini", "o3-mini"],
    page_state: state.pageState,
  });
}

async function handleRunJob(msg) {
  const requestId = msg.request_id;
  const tab = await findChatGPTTab();
  if (!tab || typeof tab.id !== "number") {
    sendWs({
      type: "error",
      request_id: requestId,
      code: "worker_unavailable",
      message: "No open ChatGPT Web tab found. Open https://chatgpt.com in Chrome and sign in.",
      retry_after: 5,
    });
    return;
  }

  state.activeRequestId = requestId;
  state.activeTabId = tab.id;
  state.tabUrl = tab.url || "";
  updateBadge();

  try {
    await chrome.tabs.sendMessage(tab.id, {
      type: "run_job",
      job: msg,
    });
  } catch (err) {
    state.activeRequestId = null;
    state.activeTabId = null;
    updateBadge();
    sendWs({
      type: "error",
      request_id: requestId,
      code: "dom_error",
      message: `Could not reach content script on ChatGPT tab (try refreshing the tab): ${String(err)}`,
    });
  }
}

async function handleCancelJob(msg) {
  const requestId = msg.request_id;
  const targetTabId = state.activeTabId;
  if (state.activeRequestId === requestId) {
    state.activeRequestId = null;
    state.activeTabId = null;
    updateBadge();
  }
  if (typeof targetTabId === "number") {
    try {
      await chrome.tabs.sendMessage(targetTabId, {
        type: "cancel_job",
        request_id: requestId,
      });
    } catch (_err) {
      // Tab may already be closed or navigated away.
    }
  }
}

function handleBridgeMessage(raw) {
  let msg;
  try {
    msg = JSON.parse(raw);
  } catch (_err) {
    return;
  }
  if (!msg || typeof msg !== "object") {
    return;
  }

  switch (msg.type) {
    case "welcome":
      state.connectionState = "connected";
      state.reconnectDelayMs = MIN_RECONNECT_MS;
      state.lastError = "";
      updateBadge();
      break;
    case "ping":
      sendWs({ type: "pong", ts: msg.ts ?? Date.now() / 1000 });
      break;
    case "run_job":
      handleRunJob(msg);
      break;
    case "cancel_job":
      handleCancelJob(msg);
      break;
    default:
      break;
  }
}

function cancelActiveTabJob() {
  const prevTabId = state.activeTabId;
  const prevReqId = state.activeRequestId;
  state.activeRequestId = null;
  state.activeTabId = null;
  if (typeof prevTabId === "number" && prevReqId) {
    try {
      const result = chrome.tabs.sendMessage(prevTabId, {
        type: "cancel_job",
        request_id: prevReqId,
      });
      if (result && typeof result.catch === "function") {
        result.catch(() => {});
      }
    } catch (_err) {
      // Ignore tab send errors (tab may be closed or navigated away).
    }
  }
}

async function connectWebSocket() {
  if (state.ws && (state.ws.readyState === WebSocket.OPEN || state.ws.readyState === WebSocket.CONNECTING)) {
    return;
  }
  clearReconnectTimer();
  state.manualDisconnect = false;
  state.connectionState = "connecting";
  state.lastError = "";
  updateBadge();

  let targetUrl;
  let ws;
  try {
    targetUrl = buildSocketUrl(state.config.wsUrl, state.config.token);
    ws = new WebSocket(targetUrl);
  } catch (err) {
    state.connectionState = "disconnected";
    state.lastError = `Invalid WebSocket URL: ${String(err)}`;
    updateBadge();
    return;
  }

  state.ws = ws;

  ws.onopen = () => {
    if (state.ws !== ws) return;
    state.connectionState = "connected";
    state.lastError = "";
    updateBadge();
    sendHello();
  };

  ws.onmessage = (event) => {
    if (state.ws !== ws) return;
    if (typeof event.data === "string") {
      handleBridgeMessage(event.data);
    }
  };

  ws.onerror = () => {
    if (state.ws !== ws) return;
    state.lastError = "WebSocket connection error.";
  };

  ws.onclose = (event) => {
    if (state.ws !== ws) return;
    state.ws = null;
    state.connectionState = "disconnected";
    cancelActiveTabJob();
    if (event.code === 4401) {
      state.lastError = "Unauthorized (4401): check Extension Token.";
      state.manualDisconnect = true;
    } else if (event.code === 4403) {
      state.lastError = "Forbidden origin (4403).";
      state.manualDisconnect = true;
    } else if (event.code === 4404) {
      state.lastError = "Server is not running with --provider extension (4404).";
    }
    updateBadge();
    scheduleReconnect();
  };
}

function disconnectWebSocket() {
  state.manualDisconnect = true;
  clearReconnectTimer();
  if (state.ws) {
    try {
      state.ws.close(1000, "User disconnected");
    } catch (_err) {
      // Ignore close error.
    }
    state.ws = null;
  }
  state.connectionState = "disconnected";
  cancelActiveTabJob();
  updateBadge();
}

function getStatusSnapshot() {
  return {
    config: { ...state.config },
    workerId: state.workerId,
    connectionState: state.connectionState,
    pageState: state.pageState,
    stateDetail: state.stateDetail,
    activeRequestId: state.activeRequestId,
    tabUrl: state.tabUrl,
    lastError: state.lastError,
  };
}

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (!message || typeof message !== "object") {
    return false;
  }

  // Messages from popup UI
  if (message.type === "popup_get_status") {
    sendResponse(getStatusSnapshot());
    return false;
  }

  if (message.type === "popup_save_config") {
    const next = {
      wsUrl: typeof message.wsUrl === "string" && message.wsUrl.trim() ? message.wsUrl.trim() : DEFAULT_CONFIG.wsUrl,
      token: typeof message.token === "string" ? message.token.trim() : "",
      autoConnect: Boolean(message.autoConnect),
    };
    state.config = next;
    chrome.storage.local.set(next).then(() => {
      sendResponse({ ok: true, status: getStatusSnapshot() });
    });
    return true;
  }

  if (message.type === "popup_connect") {
    connectWebSocket().then(() => {
      sendResponse({ ok: true, status: getStatusSnapshot() });
    });
    return true;
  }

  if (message.type === "popup_disconnect") {
    disconnectWebSocket();
    sendResponse({ ok: true, status: getStatusSnapshot() });
    return false;
  }

  // Messages from content.js
  if (message.type === "state_changed") {
    const nextState = message.page_state || "ready";
    state.pageState = nextState;
    state.stateDetail = message.detail || "";
    if (sender && sender.tab && sender.tab.url) {
      state.tabUrl = sender.tab.url;
    }
    updateBadge();
    sendWs({
      type: "state_changed",
      page_state: state.pageState,
      detail: state.stateDetail,
    });
    return false;
  }

  if (message.type === "job_started" || message.type === "delta") {
    sendWs(message);
    return false;
  }

  if (message.type === "completed" || message.type === "error") {
    if (message.request_id && state.activeRequestId === message.request_id) {
      state.activeRequestId = null;
      state.activeTabId = null;
      updateBadge();
    }
    sendWs(message);
    return false;
  }

  return false;
});

chrome.alarms.onAlarm.addListener(async (alarm) => {
  if (alarm.name !== KEEPALIVE_ALARM) {
    return;
  }
  if (!state.workerId) {
    await loadState();
  }
  if (state.config.autoConnect && !state.manualDisconnect && state.connectionState === "disconnected") {
    connectWebSocket();
  }
});

async function initialize() {
  await loadState();
  updateBadge();
  chrome.alarms.create(KEEPALIVE_ALARM, { periodInMinutes: 0.5 });
  if (state.config.autoConnect) {
    connectWebSocket();
  }
}

chrome.runtime.onInstalled.addListener(() => {
  initialize();
});

chrome.runtime.onStartup.addListener(() => {
  initialize();
});

initialize();
