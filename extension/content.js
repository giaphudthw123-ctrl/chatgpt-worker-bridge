"use strict";

/**
 * Centralized DOM selectors for ChatGPT Web with ordered fallback arrays.
 * Update selectors here if ChatGPT Web updates its DOM attributes.
 */
const SELECTORS = {
  composer: [
    "#prompt-textarea",
    'textarea[data-id="root"]',
    'div[contenteditable="true"][id="prompt-textarea"]',
    'div[contenteditable="true"][role="textbox"]',
  ],
  sendButton: [
    'button[data-testid="send-button"]',
    'button[aria-label="Send prompt"]',
    'form button[type="submit"]',
  ],
  stopButton: [
    'button[data-testid="stop-button"]',
    'button[aria-label="Stop generating"]',
    'button[aria-label="Stop streaming"]',
  ],
  assistantMessages: [
    '[data-message-author-role="assistant"]',
    'article[data-testid^="conversation-turn-"] [data-message-author-role="assistant"]',
  ],
  // Passive detection markers ONLY. This extension NEVER solves or bypasses challenges.
  challengeMarkers: [
    "#challenge-running",
    "#challenge-stage",
    'iframe[src*="challenges.cloudflare.com"]',
    'iframe[src*="turnstile"]',
    'form[action*="/cdn-cgi/challenge-platform"]',
  ],
  loginMarkers: [
    'button[data-testid="login-button"]',
    'a[href*="/auth/login"]',
    'form[action*="/auth/login"]',
  ],
};

const POLL_INTERVAL_MS = 200;
const STABILIZE_MS = 800;
const STATE_CHECK_INTERVAL_MS = 2000;
const MAX_WAIT_FOR_SEND_MS = 3000;

let lastReportedState = null;
let activeJob = null;

function queryFirst(selectors) {
  for (const selector of selectors) {
    const el = document.querySelector(selector);
    if (el) {
      return el;
    }
  }
  return null;
}

function queryAllFirst(selectors) {
  for (const selector of selectors) {
    const nodes = document.querySelectorAll(selector);
    if (nodes && nodes.length > 0) {
      return Array.from(nodes);
    }
  }
  return [];
}

/**
 * Passively inspects the current URL and DOM to detect login walls or
 * anti-bot challenge screens. Never clicks, solves, or modifies challenges.
 */
function detectPageState() {
  const href = String(window.location.href || "");
  const pathname = String(window.location.pathname || "");

  if (href.includes("/cdn-cgi/challenge-platform") || queryFirst(SELECTORS.challengeMarkers)) {
    return {
      pageState: "challenge_detected",
      detail: "Anti-bot challenge detected in browser tab. Please complete it manually.",
    };
  }

  const hasComposer = Boolean(queryFirst(SELECTORS.composer));
  if (!hasComposer && (pathname.startsWith("/auth/login") || queryFirst(SELECTORS.loginMarkers))) {
    return {
      pageState: "auth_required",
      detail: "ChatGPT login required in browser tab. Please sign in manually.",
    };
  }

  return {
    pageState: "ready",
    detail: "",
  };
}

function emitMessage(payload) {
  try {
    chrome.runtime.sendMessage(payload);
  } catch (_err) {
    // Service worker may be restarting.
  }
}

function reportPageStateIfChanged(force = false) {
  const detected = detectPageState();
  if (force || detected.pageState !== lastReportedState) {
    lastReportedState = detected.pageState;
    emitMessage({
      type: "state_changed",
      page_state: detected.pageState,
      detail: detected.detail,
    });
  }
  return detected;
}

function setComposerText(composer, text) {
  composer.focus();
  if (composer.tagName === "TEXTAREA" || composer.tagName === "INPUT") {
    const nativeSetter = Object.getOwnPropertyDescriptor(
      window.HTMLTextAreaElement.prototype,
      "value"
    )?.set;
    if (nativeSetter) {
      nativeSetter.call(composer, text);
    } else {
      composer.value = text;
    }
    composer.dispatchEvent(new InputEvent("input", { bubbles: true, inputType: "insertText", data: text }));
    composer.dispatchEvent(new Event("change", { bubbles: true }));
    return;
  }

  // Contenteditable composer
  composer.textContent = text;
  composer.dispatchEvent(new InputEvent("input", { bubbles: true, inputType: "insertText", data: text }));
}

function readAssistantText(node) {
  if (!node) {
    return "";
  }
  return (node.innerText || node.textContent || "").trimEnd();
}

function cleanupActiveJob() {
  if (!activeJob) {
    return;
  }
  if (activeJob.observer) {
    activeJob.observer.disconnect();
  }
  if (activeJob.pollTimer !== null) {
    clearInterval(activeJob.pollTimer);
  }
  activeJob = null;
}

function failActiveJob(code, message, retryAfter = null) {
  if (!activeJob) {
    return;
  }
  const requestId = activeJob.requestId;
  cleanupActiveJob();
  emitMessage({
    type: "error",
    request_id: requestId,
    code,
    message,
    retry_after: retryAfter,
  });
}

function waitForSendButton(timeoutMs) {
  return new Promise((resolve) => {
    const started = Date.now();
    const check = () => {
      const btn = queryFirst(SELECTORS.sendButton);
      if (btn && !btn.disabled) {
        resolve(btn);
        return;
      }
      if (Date.now() - started >= timeoutMs) {
        resolve(btn);
        return;
      }
      setTimeout(check, 100);
    };
    check();
  });
}

async function runJob(job) {
  const requestId = job.request_id;
  if (activeJob) {
    emitMessage({
      type: "error",
      request_id: requestId,
      code: "worker_unavailable",
      message: "Another job is already running in this ChatGPT tab.",
      retry_after: 5,
    });
    return;
  }

  // Passive safety check before touching the DOM.
  const stateCheck = reportPageStateIfChanged(true);
  if (stateCheck.pageState !== "ready") {
    emitMessage({
      type: "error",
      request_id: requestId,
      code: stateCheck.pageState,
      message: stateCheck.detail,
      retry_after: 30,
    });
    return;
  }

  const composer = queryFirst(SELECTORS.composer);
  if (!composer) {
    emitMessage({
      type: "error",
      request_id: requestId,
      code: "dom_error",
      message: "ChatGPT prompt composer not found. Ensure a chat page is open and signed in.",
    });
    return;
  }

  const promptText = job.context ? `${job.context}\n\n${job.prompt}` : String(job.prompt || "");
  const initialCount = queryAllFirst(SELECTORS.assistantMessages).length;

  const jobState = {
    requestId,
    initialCount,
    lastText: "",
    lastChangeAt: Date.now(),
    startedAt: Date.now(),
    sawGeneration: false,
    cancelled: false,
    observer: null,
    pollTimer: null,
  };
  activeJob = jobState;

  let sendButton;
  try {
    setComposerText(composer, promptText);
    sendButton = await waitForSendButton(MAX_WAIT_FOR_SEND_MS);
  } catch (err) {
    if (activeJob === jobState) {
      cleanupActiveJob();
    }
    emitMessage({
      type: "error",
      request_id: requestId,
      code: "dom_error",
      message: `Failed to interact with ChatGPT composer: ${String(err)}`,
    });
    return;
  }

  if (activeJob !== jobState || jobState.cancelled) {
    return;
  }

  if (!sendButton || sendButton.disabled) {
    cleanupActiveJob();
    emitMessage({
      type: "error",
      request_id: requestId,
      code: "dom_error",
      message: "ChatGPT send button not found or disabled.",
    });
    return;
  }

  sendButton.click();
  emitMessage({ type: "job_started", request_id: requestId });

  const inspectProgress = () => {
    if (activeJob !== jobState || jobState.cancelled) {
      return;
    }

    // Passive safety check during streaming: pause and fail immediately on auth/challenge.
    const currentState = reportPageStateIfChanged(false);
    if (currentState.pageState !== "ready") {
      failActiveJob(currentState.pageState, currentState.detail, 30);
      return;
    }

    const stopBtn = queryFirst(SELECTORS.stopButton);
    if (stopBtn) {
      jobState.sawGeneration = true;
    }

    const assistantNodes = queryAllFirst(SELECTORS.assistantMessages);
    let currentText = "";
    if (assistantNodes.length > jobState.initialCount) {
      currentText = readAssistantText(assistantNodes[assistantNodes.length - 1]);
    }

    if (currentText && currentText !== jobState.lastText) {
      if (currentText.startsWith(jobState.lastText)) {
        const delta = currentText.slice(jobState.lastText.length);
        if (delta) {
          emitMessage({ type: "delta", request_id: requestId, text: delta });
        }
      } else {
        let prefixLen = 0;
        const maxPrefix = Math.min(jobState.lastText.length, currentText.length);
        while (prefixLen < maxPrefix && jobState.lastText[prefixLen] === currentText[prefixLen]) {
          prefixLen += 1;
        }
        if (currentText.length > jobState.lastText.length) {
          const newSuffix = currentText.slice(Math.max(prefixLen, jobState.lastText.length));
          if (newSuffix) {
            emitMessage({ type: "delta", request_id: requestId, text: newSuffix });
          }
        }
      }
      jobState.lastText = currentText;
      jobState.lastChangeAt = Date.now();
      jobState.sawGeneration = true;
    }

    const elapsedSinceChange = Date.now() - jobState.lastChangeAt;
    const isGenerating = Boolean(stopBtn);
    if (!isGenerating && jobState.sawGeneration && jobState.lastText && elapsedSinceChange >= STABILIZE_MS) {
      const finalText = jobState.lastText;
      cleanupActiveJob();
      emitMessage({
        type: "completed",
        request_id: requestId,
        text: finalText,
      });
    }
  };

  jobState.observer = new MutationObserver(() => {
    inspectProgress();
  });
  jobState.observer.observe(document.body, {
    childList: true,
    subtree: true,
    characterData: true,
  });
  jobState.pollTimer = setInterval(inspectProgress, POLL_INTERVAL_MS);
}

function cancelJob(requestId) {
  if (!activeJob || (requestId && activeJob.requestId !== requestId)) {
    return;
  }
  activeJob.cancelled = true;
  const stopButton = queryFirst(SELECTORS.stopButton);
  if (stopButton) {
    stopButton.click();
  }
  cleanupActiveJob();
}

chrome.runtime.onMessage.addListener((message) => {
  if (!message || typeof message !== "object") {
    return;
  }
  if (message.type === "run_job" && message.job) {
    runJob(message.job);
  } else if (message.type === "cancel_job") {
    cancelJob(message.request_id);
  }
});

// Passive periodic page state check.
reportPageStateIfChanged(true);
setInterval(() => {
  const detected = reportPageStateIfChanged(false);
  if (activeJob && detected.pageState !== "ready") {
    failActiveJob(detected.pageState, detected.detail, 30);
  }
}, STATE_CHECK_INTERVAL_MS);
