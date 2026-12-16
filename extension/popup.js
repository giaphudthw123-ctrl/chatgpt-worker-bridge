"use strict";

const connBadge = document.getElementById("connBadge");
const pageBadge = document.getElementById("pageBadge");
const workerIdEl = document.getElementById("workerId");
const activeReqEl = document.getElementById("activeReq");
const errorBox = document.getElementById("errorBox");
const wsUrlInput = document.getElementById("wsUrl");
const tokenInput = document.getElementById("token");
const autoConnectInput = document.getElementById("autoConnect");
const saveBtn = document.getElementById("saveBtn");
const connectBtn = document.getElementById("connectBtn");
const disconnectBtn = document.getElementById("disconnectBtn");

let formInitialized = false;

function renderStatus(status) {
  if (!status) {
    return;
  }

  if (!formInitialized && status.config) {
    wsUrlInput.value = status.config.wsUrl || "ws://127.0.0.1:8765/ws/extension";
    tokenInput.value = status.config.token || "";
    autoConnectInput.checked = Boolean(status.config.autoConnect);
    formInitialized = true;
  }

  connBadge.className = "badge";
  if (status.connectionState === "connected") {
    connBadge.textContent = "Connected";
    connBadge.classList.add("badge-ok");
  } else if (status.connectionState === "connecting") {
    connBadge.textContent = "Connecting...";
    connBadge.classList.add("badge-warn");
  } else {
    connBadge.textContent = "Disconnected";
  }

  pageBadge.className = "badge";
  if (status.pageState === "auth_required") {
    pageBadge.textContent = "Login Required";
    pageBadge.classList.add("badge-err");
  } else if (status.pageState === "challenge_detected") {
    pageBadge.textContent = "Challenge — solve manually";
    pageBadge.classList.add("badge-err");
  } else if (status.activeRequestId) {
    pageBadge.textContent = "Busy";
    pageBadge.classList.add("badge-busy");
  } else {
    pageBadge.textContent = "Ready";
    pageBadge.classList.add("badge-ok");
  }

  workerIdEl.textContent = status.workerId || "-";
  activeReqEl.textContent = status.activeRequestId || "None";

  const alertMsg = status.lastError || (status.pageState !== "ready" ? status.stateDetail : "");
  if (alertMsg) {
    errorBox.textContent = alertMsg;
    errorBox.style.display = "block";
  } else {
    errorBox.textContent = "";
    errorBox.style.display = "none";
  }
}

function refreshStatus() {
  chrome.runtime.sendMessage({ type: "popup_get_status" }, (response) => {
    if (!chrome.runtime.lastError && response) {
      renderStatus(response);
    }
  });
}

function saveConfig(callback) {
  chrome.runtime.sendMessage(
    {
      type: "popup_save_config",
      wsUrl: wsUrlInput.value.trim(),
      token: tokenInput.value.trim(),
      autoConnect: autoConnectInput.checked,
    },
    (response) => {
      if (!chrome.runtime.lastError && response && response.status) {
        renderStatus(response.status);
      }
      if (callback) {
        callback();
      }
    }
  );
}

saveBtn.addEventListener("click", () => {
  saveConfig();
});

connectBtn.addEventListener("click", () => {
  saveConfig(() => {
    chrome.runtime.sendMessage({ type: "popup_connect" }, (response) => {
      if (!chrome.runtime.lastError && response && response.status) {
        renderStatus(response.status);
      }
    });
  });
});

disconnectBtn.addEventListener("click", () => {
  chrome.runtime.sendMessage({ type: "popup_disconnect" }, (response) => {
    if (!chrome.runtime.lastError && response && response.status) {
      renderStatus(response.status);
    }
  });
});

refreshStatus();
setInterval(refreshStatus, 1500);
