// JMS Queue Monitor (EOIO)
//
// Cloud Integration keeps the order of messages (exactly once in order) with exclusive JMS queues: one consumer
// reads the queue, and while the message at the head fails and is retried all successors wait behind it. The
// standard queue monitor shows such a queue as a flat list. This plugin shows it the way the PI/PO message
// monitor shows an EOIO sequence: which queues are blocked, which message blocks them and why, how many
// messages are on hold behind it, and it can cancel the blocking message so that the successors continue.
//
// For the queue that is open it also shows who writes to it and who reads it, like sender and receiver of a
// PI/PO queue: the producers come from the message processing logs of the stored messages, the consumers and
// their number of concurrent processes from the JMS adapters of the integration flows that use the queue.
//
// Data: only the OData API of the tenant that is open (MessagingQueues / MessagingMessages, on older tenants
// Queues / JmsMessages, MessageProcessingLogs for producer, consumer and the error of the blocking message,
// IntegrationDesigntimeArtifacts / IntegrationRuntimeArtifacts for the JMS adapters). Nothing is stored.
(() => {
  const PLUGIN_ID = "jmsQueueMonitor";
  const PREFIX = "jmsQueueMonitor";
  const MAX_MESSAGES = 2000; // messages loaded per queue
  const MAX_PAGES = 20; // server side pages followed per queue
  const MAX_ROWS = 500; // rows rendered in the message table
  const DEFAULT_STUCK_MINUTES = 15;
  const PARALLEL_CALLS = 4;
  const WRITER_LOOKUP = 200; // messages per queue whose producer is looked up in the message processing logs
  const WRITER_CHUNK = 15; // log ids per request of that lookup
  const WRITER_LOOKUP_SINGLE = 40; // the same on a tenant that needs one request per message
  const FLOW_CACHE_MS = 5 * 60000; // how long the adapter settings of an integration flow are kept
  const FLOW_LIMIT = 12; // integration flows per queue whose adapter settings are read
  const STATE_ORDER = ["blocked", "stuck", "stopped", "errors", "loaderror", "ok", "unknown", "empty"];
  const STATE_LABEL = { blocked: "Blocked", stuck: "No progress", stopped: "Stopped", errors: "Failed messages", ok: "In order", loaderror: "Not readable", unknown: "–", empty: "Empty" };
  const MESSAGE_LABEL = { blocking: "Blocking", processing: "Next", stuck: "Next (waiting)", stopped: "Stopped", holding: "Holding", failed: "Failed", overdue: "Overdue", waiting: "Waiting" };

  const state = {
    api: null, // "messaging" (MessagingQueues) or "legacy" (Queues), detected on the first load
    root: null,
    queues: [],
    details: {}, // queue name -> { messages, total, truncated, mpl, error, loadedAt }
    extras: {}, // queue name -> { errorText, usedBy, topology } loaded when the queue is opened
    flows: {}, // integration flow id -> { at, promise } of its JMS adapters and deployment
    writers: {}, // message processing log id -> { flow, status } of the flow that wrote a queue message, null if unknown
    writersOneByOne: false,
    contentApi: null, // base path that answered for IntegrationDesigntimeArtifacts
    broker: null,
    selected: null,
    queueFilter: "",
    messageFilter: "",
    onlyEoio: false,
    onlyProblems: false,
    checked: {}, // jms message id -> true, selection in the message table
    loading: false,
    loadError: null,
    loadedAt: 0,
    run: 0,
    timer: null,
    autoRefresh: 0,
    stuckMinutes: DEFAULT_STUCK_MINUTES,
    payload: null, // { message, files, bytes, error, logs } while the payload view is open
    lastBackgroundCheck: 0,
    backgroundRunning: false,
    notified: {}, // queue name -> jms id of the blocking message a toast was shown for
    headSeen: {}, // queue name -> { jmsId, at, changed }: when a message was first seen at the head of its queue
  };

  const CSS = `
    .${PREFIX} { color: var(--cpih-text); font-family: var(--cpih-font); font-size: 0.875rem; text-align: left; }
    .${PREFIX}_bar { display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem 1rem; margin-bottom: 0.75rem; }
    .${PREFIX}_bar label { display: inline-flex; align-items: center; gap: 0.35rem; cursor: pointer; }
    .${PREFIX}_grow { flex: 1 1 auto; }
    .${PREFIX}_muted { color: var(--cpih-text-muted); }
    .${PREFIX}_field { padding: 0.35rem 0.5rem; border: 1px solid var(--cpih-btn-border); border-radius: var(--cpih-radius-small); background: var(--cpih-field-bg); color: var(--cpih-text); font: inherit; min-width: 12rem; }
    .${PREFIX}_tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(9rem, 1fr)); gap: 0.5rem; margin-bottom: 0.75rem; }
    .${PREFIX}_tile { border: 1px solid var(--cpih-border); border-radius: var(--cpih-radius); padding: 0.5rem 0.75rem; background: var(--cpih-bg); }
    .${PREFIX}_tile b { display: block; font-size: 1.4rem; line-height: 1.3; }
    .${PREFIX}_tile_bad { border-color: var(--cpih-error-border); background: var(--cpih-error-bg); }
    .${PREFIX}_tile_warn { border-color: var(--cpih-warning-border); background: var(--cpih-warning-bg); }
    .${PREFIX}_layout { display: grid; grid-template-columns: minmax(18rem, 30%) 1fr; gap: 1rem; align-items: start; }
    @media (max-width: 1100px) { .${PREFIX}_layout { grid-template-columns: 1fr; } }
    .${PREFIX}_pane { border: 1px solid var(--cpih-border); border-radius: var(--cpih-radius); background: var(--cpih-bg); min-width: 0; }
    .${PREFIX}_pane > h4 { margin: 0; padding: 0.6rem 0.75rem; border-bottom: 1px solid var(--cpih-border); font-size: 0.95rem; }
    .${PREFIX}_scroll { overflow: auto; max-height: 62vh; }
    .${PREFIX}_table { width: 100%; border-collapse: collapse; }
    .${PREFIX}_table th, .${PREFIX}_table td { padding: 0.4rem 0.6rem; border-bottom: 1px solid var(--cpih-border); text-align: left; vertical-align: top; white-space: nowrap; }
    .${PREFIX}_table th { position: sticky; top: 0; z-index: 1; background: var(--cpih-bg-subtle); font-weight: 600; }
    .${PREFIX}_table td.${PREFIX}_wrap { white-space: normal; word-break: break-all; }
    .${PREFIX}_table td.${PREFIX}_num, .${PREFIX}_table th.${PREFIX}_num { text-align: right; }
    .${PREFIX}_queues tbody tr { cursor: pointer; }
    .${PREFIX}_queues tbody tr:hover { background: var(--cpih-bg-hover); }
    .${PREFIX}_queues tbody tr.${PREFIX}_selected { background: var(--cpih-info-bg); box-shadow: inset 3px 0 0 var(--cpih-brand); }
    .${PREFIX}_row_head td { background: var(--cpih-bg-subtle); font-weight: 600; }
    .${PREFIX}_chip { display: inline-block; padding: 0.05rem 0.5rem; border-radius: 1rem; border: 1px solid var(--cpih-border-strong); font-size: 0.75rem; font-weight: 600; line-height: 1.5; white-space: nowrap; }
    .${PREFIX}_chip_blocked, .${PREFIX}_chip_blocking, .${PREFIX}_chip_failed, .${PREFIX}_chip_errors { border-color: var(--cpih-error-border); background: var(--cpih-error-bg); color: var(--cpih-negative); }
    .${PREFIX}_chip_stuck, .${PREFIX}_chip_stopped, .${PREFIX}_chip_holding, .${PREFIX}_chip_overdue { border-color: var(--cpih-warning-border); background: var(--cpih-warning-bg); color: var(--cpih-orange); }
    .${PREFIX}_chip_ok, .${PREFIX}_chip_processing { border-color: var(--cpih-success-border); background: var(--cpih-success-bg); color: var(--cpih-positive); }
    .${PREFIX}_chip_eoio { border-color: var(--cpih-info-border); background: var(--cpih-info-bg); color: var(--cpih-link); }
    .${PREFIX}_banner { margin: 0.75rem; padding: 0.6rem 0.75rem; border-radius: var(--cpih-radius); border: 1px solid var(--cpih-border); border-left-width: 4px; }
    .${PREFIX}_banner_blocked, .${PREFIX}_banner_errors { border-color: var(--cpih-error-border); background: var(--cpih-error-bg); }
    .${PREFIX}_banner_stuck, .${PREFIX}_banner_stopped { border-color: var(--cpih-warning-border); background: var(--cpih-warning-bg); }
    .${PREFIX}_banner_ok { border-color: var(--cpih-success-border); background: var(--cpih-success-bg); }
    .${PREFIX}_banner p { margin: 0.25rem 0; }
    .${PREFIX}_banner pre, .${PREFIX}_pre { margin: 0.5rem 0; padding: 0.5rem; max-height: 11rem; overflow: auto; white-space: pre-wrap; word-break: break-word; background: var(--cpih-bg); border: 1px solid var(--cpih-border); border-radius: var(--cpih-radius-small); font-family: var(--cpih-mono); font-size: 0.8rem; }
    .${PREFIX}_actions { display: flex; flex-wrap: wrap; gap: 0.5rem; margin-top: 0.5rem; }
    .${PREFIX}_head { display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem; padding: 0.6rem 0.75rem; border-bottom: 1px solid var(--cpih-border); }
    .${PREFIX}_head strong { font-size: 1rem; word-break: break-all; }
    .${PREFIX}_mono { font-family: var(--cpih-mono); font-size: 0.8rem; }
    .${PREFIX}_clip { display: inline-block; max-width: 13rem; overflow: hidden; text-overflow: ellipsis; vertical-align: bottom; }
    .${PREFIX}_link { color: var(--cpih-link); cursor: pointer; text-decoration: none; background: none; border: 0; padding: 0; font: inherit; }
    .${PREFIX}_link:hover { text-decoration: underline; }
    .${PREFIX}_empty { padding: 1.5rem; text-align: center; color: var(--cpih-text-muted); }
    .${PREFIX}_section { margin: 0.75rem; }
    .${PREFIX}_section h5 { margin: 0 0 0.35rem; font-size: 0.9rem; }
    .${PREFIX}_topology { display: grid; grid-template-columns: minmax(0, 1fr) auto minmax(0, 0.8fr) auto minmax(0, 1fr); gap: 0.5rem; align-items: stretch; }
    @media (max-width: 900px) { .${PREFIX}_topology { grid-template-columns: 1fr; } .${PREFIX}_arrow { transform: rotate(90deg); justify-self: center; } }
    .${PREFIX}_lane { display: flex; flex-direction: column; gap: 0.5rem; min-width: 0; }
    .${PREFIX}_lane > h5 { margin: 0; font-size: 0.75rem; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--cpih-text-muted); }
    .${PREFIX}_arrow { align-self: center; font-size: 1.4rem; line-height: 1; color: var(--cpih-text-muted); padding-top: 1.2rem; }
    .${PREFIX}_card { border: 1px solid var(--cpih-border); border-radius: var(--cpih-radius); padding: 0.5rem 0.65rem; background: var(--cpih-bg-subtle); min-width: 0; }
    .${PREFIX}_card_queue { border-color: var(--cpih-info-border); background: var(--cpih-info-bg); flex: 1 1 auto; }
    .${PREFIX}_card_none { border-style: dashed; background: none; color: var(--cpih-text-muted); }
    .${PREFIX}_card p { margin: 0.2rem 0 0; }
    .${PREFIX}_card_title { display: flex; flex-wrap: wrap; align-items: center; gap: 0.35rem; font-weight: 600; word-break: break-all; }
    .${PREFIX}_big { font-size: 1.1rem; font-weight: 600; }
  `;

  // ---------------------------------------------------------------- small helpers

  function el(tag, props, children) {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(props || {})) {
      if (value === undefined || value === null || value === false) continue;
      if (key === "class") node.className = value;
      else if (key === "text") node.textContent = value;
      else if (key.startsWith("on")) node.addEventListener(key.substring(2), value);
      else if (key === "checked" || key === "disabled" || key === "value") node[key] = value;
      else node.setAttribute(key, value === true ? "" : value);
    }
    for (const child of [].concat(children || [])) {
      if (child === null || child === undefined || child === false) continue;
      node.append(child);
    }
    return node;
  }

  const cls = (...names) =>
    names
      .filter(Boolean)
      .map((name) => `${PREFIX}_${name}`)
      .join(" ");
  const chip = (kind, label) => el("span", { class: cls("chip", "chip_" + kind), text: label });
  const button = (label, onclick, extra) => el("button", { type: "button", class: "ui mini button " + (extra?.class || ""), title: extra?.title, disabled: extra?.disabled, onclick, text: label });

  function toBool(value) {
    if (value === true || value === 1 || value === "1" || value === "true") return true;
    if (value === false || value === 0 || value === "0" || value === "false") return false;
    return null;
  }

  function toCount(value) {
    const number = Number(value);
    return Number.isFinite(number) ? number : 0;
  }

  // Edm.Int64 timestamps arrive as strings with milliseconds, Edm.DateTime as /Date(ms)/. 0 and empty mean "not set"
  function toTime(value) {
    if (value === null || value === undefined || value === "") return null;
    const wrapped = /\/Date\((-?\d+)/.exec(String(value));
    const number = wrapped ? Number(wrapped[1]) : Number(value);
    if (Number.isFinite(number)) return number > 0 ? number : null;
    const parsed = Date.parse(String(value));
    return Number.isFinite(parsed) ? parsed : null;
  }

  const formatTime = (time) => (time ? new Date(time).toLocaleString() : "");

  function formatDuration(milliseconds) {
    if (milliseconds === null || milliseconds === undefined || !Number.isFinite(milliseconds)) return "";
    const seconds = Math.max(0, Math.round(milliseconds / 1000));
    if (seconds < 60) return seconds + " s";
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return minutes + " min";
    const hours = Math.floor(minutes / 60);
    if (hours < 48) return hours + " h " + (minutes % 60) + " min";
    return Math.floor(hours / 24) + " d " + (hours % 24) + " h";
  }

  const plural = (count, word) => `${count} ${word}${count === 1 ? "" : "s"}`;
  const shortId = (id) => (String(id).length > 28 ? String(id).substring(0, 12) + "…" + String(id).slice(-12) : String(id));

  async function mapLimit(items, limit, worker) {
    const results = new Array(items.length);
    let next = 0;
    const lanes = Array.from({ length: Math.min(limit, items.length) }, async () => {
      while (next < items.length) {
        const index = next++;
        results[index] = await worker(items[index], index);
      }
    });
    await Promise.all(lanes);
    return results;
  }

  // ---------------------------------------------------------------- tenant api

  const apiBase = () => "/" + (cpiData.urlExtension || "") + (cpiData.runtimePathExtension || "") + "odata/api/v1/";
  const odataKey = (value) => encodeURIComponent(String(value).replace(/'/g, "''"));
  const odataString = (value) => encodeURIComponent("'" + String(value).replace(/'/g, "''") + "'");

  function httpError(response, what) {
    const status = response?.status || 0;
    const error = new Error(`${what} failed (HTTP ${status || "error"})`);
    error.status = status;
    return error;
  }

  // silent calls: the plugin shows its own errors, and the background check must not raise toasts
  async function apiCall(method, path, { accept = "application/json", csrf = false } = {}) {
    const response = await makeCallPromiseV2(method, apiBase() + path, false, accept, null, csrf, null, false);
    if (!response || !response.successful) throw httpError(response, method + " " + path.split("?")[0]);
    return response.responseText;
  }

  function odataRows(text) {
    const data = JSON.parse(text).d;
    if (Array.isArray(data)) return { rows: data, next: null };
    if (Array.isArray(data?.results)) return { rows: data.results, next: data.__next || null };
    return { rows: data ? [data] : [], next: null };
  }

  // follows server side paging. only the skiptoken of the next link is used, its host and path may be the public api
  async function odataList(path, maxRows) {
    const separator = path.includes("?") ? "&" : "?";
    let rows = [];
    let token = "";
    let truncated = false;
    for (let page = 0; page < MAX_PAGES; page++) {
      const result = odataRows(await apiCall("GET", path + separator + "$format=json" + token));
      rows = rows.concat(result.rows);
      const skip = result.next ? /[?&](\$skiptoken=[^&]+)/.exec(result.next) : null;
      if (!skip) break;
      if (rows.length >= maxRows || page === MAX_PAGES - 1) {
        truncated = true;
        break;
      }
      token = "&" + skip[1];
    }
    return { rows, truncated };
  }

  function normalizeQueue(row) {
    if ("queueName" in row) return { name: row.queueName, entries: toCount(row.numberOfMessages), active: toBool(row.active), exclusive: toBool(row.exclusive) };
    return { name: row.Name, entries: toCount(row.NumbOfMsgs), active: toBool(row.Active), exclusive: toBool(row.Exclusive) };
  }

  function normalizeMessage(row, queueName, api) {
    const modern = "jmsMessageId" in row;
    const pick = (modernName, legacyName) => (modern ? row[modernName] : row[legacyName]);
    return {
      api,
      queue: queueName,
      jmsId: pick("jmsMessageId", "Msgid"),
      failed: toBool(pick("failed", "Failed")) === true,
      mplId: pick("mplId", "Mplid") || "",
      createdAt: toTime(pick("createdAt", "CreatedAt")),
      retryCount: toCount(pick("retryCount", "RetryCount")),
      nextRetry: toTime(pick("nextRetry", "NextRetry")),
      overdueAt: toTime(pick("overdueAt", "OverdueAt")),
      expiresAt: toTime(pick("expirationDate", "ExpirationDate")),
      sender: pick("sender", "SapSender") || "",
      receiver: pick("receiver", "SapReceiver") || "",
      messageType: pick("messageType", "SapMsgType") || "",
      applicationId: pick("applicationId", "SapApplicationId") || "",
      correlationId: pick("correlationId", "SapMplCorrelationId") || "",
      customStatus: pick("customStatus", "SapMessageProcessingLogCustomStatus") || "",
    };
  }

  // the queue entities were renamed with the JMS OData API of 2026. try the new ones first, older tenants answer
  // with an error and get the old ones
  async function fetchQueues() {
    const sources = { messaging: "MessagingQueues", legacy: "Queues" };
    const order = state.api === "legacy" ? ["legacy", "messaging"] : ["messaging", "legacy"];
    let firstError = null;
    for (const api of order) {
      try {
        const { rows } = await odataList(sources[api], 5000);
        state.api = api;
        return rows.map(normalizeQueue).filter((queue) => queue.name);
      } catch (error) {
        firstError = firstError || error;
      }
    }
    throw firstError;
  }

  async function fetchMessages(queue) {
    const path = state.api === "legacy" ? `Queues('${odataKey(queue.name)}')/Messages` : `MessagingQueues('${odataKey(queue.name)}')/MessagingMessages`;
    const { rows, truncated } = await odataList(path, MAX_MESSAGES);
    const messages = rows.map((row) => normalizeMessage(row, queue.name, state.api)).filter((message) => message.jmsId);
    // queue order: the time the message was stored in the queue. messages without a time keep the server order at the end
    messages.forEach((message, index) => (message.index = index));
    messages.sort((a, b) => (a.createdAt ?? Infinity) - (b.createdAt ?? Infinity) || a.index - b.index);
    // the tenant does not always return every message of a big queue. a few missing ones are messages that were
    // consumed between the two calls
    const missing = queue.entries - messages.length;
    return { messages, truncated: truncated || missing > Math.max(2, queue.entries * 0.05) };
  }

  const messagePath = (message) =>
    message.api === "legacy"
      ? `JmsMessages(Msgid='${odataKey(message.jmsId)}',Name='${odataKey(message.queue)}',Failed=${message.failed ? "true" : "false"})`
      : `MessagingMessages(jmsMessageId='${odataKey(message.jmsId)}',queueName='${odataKey(message.queue)}')`;

  // message processing logs that belong to a queue message. the log id stored with the message is the one of the
  // flow that wrote it, the consuming flow writes its own log with the same correlation id. a log in status RETRY
  // with that correlation id is the consumer that currently fails
  async function fetchMplInfo(message) {
    const select = "&$select=MessageGuid,CorrelationId,Status,IntegrationFlowName,LogStart,LogEnd,CustomStatus&$orderby=LogEnd desc&$top=50&$format=json";
    const query = async (filter) => odataRows(await apiCall("GET", "MessageProcessingLogs?$filter=" + filter + select)).rows;
    let correlationId = message.correlationId;
    let logs = [];
    if (!correlationId && message.mplId) {
      logs = await query("MessageGuid eq " + odataString(message.mplId));
      correlationId = logs[0]?.CorrelationId || "";
    }
    if (correlationId) logs = await query("CorrelationId eq " + odataString(correlationId));
    if (!logs.length) return null;
    const newest = (status) => logs.filter((entry) => entry.Status === status).sort((a, b) => (toTime(b.LogStart) || 0) - (toTime(a.LogStart) || 0))[0] || null;
    return { retry: newest("RETRY"), failed: newest("FAILED"), writer: logs.find((entry) => entry.MessageGuid === message.mplId) || null, logs };
  }

  async function fetchErrorText(messageGuid) {
    const text = await apiCall("GET", `MessageProcessingLogs('${odataKey(messageGuid)}')/ErrorInformation/$value`, { accept: "text/plain" });
    return text.trim();
  }

  // integration flows that write to or read from the queue (Where-Used of the standard monitor)
  async function fetchUsedBy(queueName) {
    const { rows } = await odataList(`Queues('${odataKey(queueName)}')/Artifacts`, 200);
    return rows.map((row) => ({ name: row.Name || row.Id || "", id: row.Id || row.Name || "" })).filter((artifact) => artifact.name);
  }

  const writerLookup = () => (state.writersOneByOne ? WRITER_LOOKUP_SINGLE : WRITER_LOOKUP);

  // the flow that wrote a queue message is the flow of the message processing log stored with the message.
  // looked up in chunks and remembered, the answer does not change
  async function fetchWriters(messages) {
    if (Object.keys(state.writers).length > 20000) state.writers = {};
    const missing = () => [
      ...new Set(
        messages
          .slice(0, writerLookup())
          .map((message) => message.mplId)
          .filter((id) => id && !(id in state.writers))
      ),
    ];
    const query = async (chunk) => {
      const filter = chunk.map((id) => "MessageGuid eq " + odataString(id)).join(" or ");
      const { rows } = odataRows(await apiCall("GET", "MessageProcessingLogs?$filter=" + filter + "&$select=MessageGuid,IntegrationFlowName,Status&$format=json"));
      chunk.forEach((id) => (state.writers[id] = null));
      rows.forEach((row) => (state.writers[row.MessageGuid] = { flow: row.IntegrationFlowName || "", status: row.Status || "" }));
    };
    if (!state.writersOneByOne) {
      const ids = missing();
      const chunks = [];
      for (let start = 0; start < ids.length; start += WRITER_CHUNK) chunks.push(ids.slice(start, start + WRITER_CHUNK));
      if (!chunks.length) return;
      try {
        await query(chunks[0]);
      } catch (error) {
        if (chunks[0].length < 2) return;
        // the tenant does not take several ids in one filter: one request per message from now on, for fewer messages
        state.writersOneByOne = true;
      }
      if (!state.writersOneByOne) return void (await mapLimit(chunks.slice(1), PARALLEL_CALLS, (chunk) => query(chunk).catch(() => {})));
    }
    await mapLimit(missing(), PARALLEL_CALLS, (id) => query([id]).catch(() => {}));
  }

  const unescapeProperty = (text) => text.replace(/\\u([0-9a-fA-F]{4})|\\(.)/g, (all, hex, char) => (hex ? String.fromCharCode(parseInt(hex, 16)) : ({ n: "\n", t: "\t", r: "\r", f: "\f" }[char] ?? char)));

  // parameters.prop of an integration flow: the values of its externalized parameters (java properties format)
  function parseProperties(text) {
    const values = {};
    const lines = text.split(/\r?\n/);
    for (let index = 0; index < lines.length; index++) {
      let line = lines[index].trimStart();
      if (!line || line[0] === "#" || line[0] === "!") continue;
      while (/(^|[^\\])(\\\\)*\\$/.test(line) && index + 1 < lines.length) line = line.slice(0, -1) + lines[++index].trimStart();
      const parts = /^((?:\\.|[^\\=:\s])*)\s*[=:]?\s*(.*)$/.exec(line);
      if (parts && parts[1]) values[unescapeProperty(parts[1])] = unescapeProperty(parts[2]);
    }
    return values;
  }

  // JMS adapters of an integration flow model (.iflw). a JMS sender adapter reads a queue (the flow consumes),
  // a JMS receiver adapter writes to one (the flow produces). {{name}} is an externalized parameter
  function parseAdapters(xml, parameters) {
    const model = new DOMParser().parseFromString(xml, "application/xml");
    const resolve = (value) => String(value ?? "").replace(/\{\{([^{}]+)\}\}/g, (all, name) => (name in parameters ? parameters[name] : all));
    const adapters = [];
    for (const messageFlow of model.getElementsByTagNameNS("*", "messageFlow")) {
      const properties = {};
      for (const property of messageFlow.getElementsByTagNameNS("*", "property")) {
        const key = property.getElementsByTagNameNS("*", "key")[0]?.textContent;
        if (key) properties[key] = property.getElementsByTagNameNS("*", "value")[0]?.textContent ?? "";
      }
      if (properties.ComponentType !== "JMS") continue;
      const consumer = /sender/i.test(properties.direction || /direction::(\w+)/.exec(properties.cmdVariantUri || "")?.[1] || "");
      const find = (pattern) => Object.keys(properties).find((key) => pattern.test(key));
      const read = (key) => (key && properties[key] !== undefined && properties[key] !== "" ? resolve(properties[key]) : null);
      adapters.push({
        role: consumer ? "consumer" : "producer",
        queue: read(consumer ? "QueueName_inbound" : "QueueName_outbound") ?? read(find(/^QueueName/i)) ?? "",
        concurrency: consumer ? (read("NumberConcurrentProcesses") ?? read(find(/concurren/i))) : null,
        retryInterval: consumer ? read("RetryInterval") : null,
        maxRetryInterval: consumer ? read("MaxRetryInterval") : null,
        exponentialBackoff: consumer ? toBool(read("ExponentialBackoff")) : null,
        deadLetterQueue: consumer ? toBool(read("useDeadLetterQueue")) : null,
      });
    }
    return adapters;
  }

  // the bundle of an integration flow from the design workspace. depending on the tenant the content api is
  // served under /api/v1 or next to the monitoring api: the first base that returns a zip is kept
  async function fetchBundle(flowId) {
    const path = `IntegrationDesigntimeArtifacts(Id='${odataKey(flowId)}',Version='active')/$value`;
    const bases = state.contentApi ? [state.contentApi] : [...new Set(["/api/v1/", apiBase()])];
    let error = null;
    for (const base of bases) {
      const response = await fetch(absolutePath(base + path), { credentials: "include" });
      let problem = response.ok ? null : httpError(response, "Download of " + flowId);
      if (!problem) {
        const bytes = new Uint8Array(await response.arrayBuffer());
        if (bytes[0] === 0x50 && bytes[1] === 0x4b) {
          state.contentApi = base;
          return JSZip.loadAsync(bytes);
        }
        problem = new Error("Download of " + flowId + " is not a zip");
      }
      // a 404 may be the wrong base, any other answer says more
      if (!error || (error.status === 404 && problem.status !== 404)) error = problem;
    }
    throw error;
  }

  async function fetchAdapters(flowId) {
    if (typeof JSZip === "undefined") throw new Error("JSZip is not available");
    const zip = await fetchBundle(flowId);
    const names = Object.keys(zip.files);
    const text = async (pattern) => {
      const name = names.find((candidate) => pattern.test(candidate) && !zip.files[candidate].dir);
      return name ? new TextDecoder().decode(await zip.files[name].async("uint8array")) : "";
    };
    const model = await text(/\.iflw$/i);
    if (!model) throw new Error("No integration flow model in the bundle of " + flowId);
    const manifest = await text(/(^|\/)MANIFEST\.MF$/i);
    return { adapters: parseAdapters(model, parseProperties(await text(/(^|\/)parameters\.prop$/i))), designVersion: /^Bundle-Version:\s*(\S+)/m.exec(manifest)?.[1] || "" };
  }

  // deployment of an integration flow: { status, version }, null if it is not deployed, undefined if unknown
  async function fetchDeployment(flowId) {
    const response = await makeCallPromiseV2("GET", `/api/v1/IntegrationRuntimeArtifacts('${odataKey(flowId)}')?$format=json`, false, "application/json", null, false, null, false);
    if (response?.successful) {
      const artifact = JSON.parse(response.responseText).d;
      return artifact ? { status: artifact.Status || "", version: artifact.Version || "" } : undefined;
    }
    return response?.status === 404 ? null : undefined;
  }

  // JMS adapters and deployment of an integration flow, kept for a few minutes: several queues share flows
  function flowInfo(flowId) {
    const cached = state.flows[flowId];
    if (cached && Date.now() - cached.at < FLOW_CACHE_MS) return cached.promise;
    const load = async () => {
      const flow = { id: flowId, adapters: null, designVersion: "", deployment: undefined, error: null };
      await Promise.all([
        fetchAdapters(flowId)
          .then((result) => Object.assign(flow, result))
          .catch((error) => (flow.error = error)),
        fetchDeployment(flowId)
          .then((deployment) => (flow.deployment = deployment))
          .catch(() => {}),
      ]);
      return flow;
    };
    state.flows[flowId] = { at: Date.now(), promise: load() };
    return state.flows[flowId].promise;
  }

  async function fetchBroker() {
    try {
      return odataRows(await apiCall("GET", "JmsBrokers('Broker1')?$format=json")).rows[0] || null;
    } catch (error) {
      return null;
    }
  }

  // ---------------------------------------------------------------- analysis

  // state of a queue. exclusive queues are EOIO sequences: the oldest message is the head, everything else holds
  function analyze(queue, detail, stuckMinutes, now) {
    const result = { state: "unknown", head: null, holding: 0, failed: 0, overdue: 0, since: null, blocker: null };
    if (!queue.entries && !detail?.messages?.length) return { ...result, state: "empty" };
    if (detail?.error) return { ...result, state: "loaderror" };
    if (!detail || !detail.messages) return result;
    const messages = detail.messages;
    result.failed = messages.filter((message) => message.failed).length;
    result.overdue = messages.filter((message) => message.overdueAt && message.overdueAt < now).length;
    if (!messages.length) return { ...result, state: "empty" };
    if (queue.exclusive !== true) return { ...result, state: result.failed ? "errors" : "ok" };

    const head = messages[0];
    result.head = head;
    result.holding = messages.length - 1;
    // a message that moved to the head while we were watching has waited for its turn, not for the consumer
    result.since = detail.headSince || head.createdAt;
    const retryLog = detail.mpl?.retry || null;
    if (head.failed || head.retryCount > 0 || retryLog) {
      result.state = "blocked";
      result.blocker = retryLog || detail.mpl?.failed || null;
      result.since = toTime(retryLog?.LogStart) || result.since;
    } else if (queue.active === false) {
      result.state = "stopped";
    } else if (result.since && now - result.since > stuckMinutes * 60000) {
      result.state = "stuck";
    } else {
      result.state = "ok";
    }
    return result;
  }

  function messageStatus(message, position, queue, analysis, now) {
    if (queue.exclusive === true) {
      if (position > 0) return "holding";
      return { blocked: "blocking", stuck: "stuck", stopped: "stopped" }[analysis.state] || "processing";
    }
    if (message.failed) return "failed";
    if (message.overdueAt && message.overdueAt < now) return "overdue";
    return "waiting";
  }

  // queues with their messages. messages are loaded for exclusive queues that are not empty (to find blocked
  // sequences) and for the queues named in alsoLoad
  async function fetchOverview(alsoLoad) {
    const queues = await fetchQueues();
    const details = {};
    const wanted = queues.filter((queue) => (queue.exclusive === true && queue.entries > 0) || alsoLoad.includes(queue.name));
    await mapLimit(wanted, PARALLEL_CALLS, async (queue) => {
      details[queue.name] = await fetchDetail(queue);
    });
    trackHeads(queues, details);
    return { queues, details };
  }

  const flowKey = (name) =>
    String(name)
      .toLowerCase()
      .replace(/[^a-z0-9]/g, "");
  const sameArtifact = (a, b) => flowKey(a) === flowKey(b);

  // who writes to a queue and who reads it. evidence: a JMS adapter of the flow that is configured for the queue,
  // the message processing logs (the flow that wrote a stored message, the flow that fails on the first one).
  // Where-Used names the flows that use the queue, their role comes from the other two
  function buildTopology(queue, detail, extras) {
    const entries = [];
    const index = {};
    const entry = (id, name) => {
      let found = index[flowKey(id)] || (name ? index[flowKey(name)] : null);
      if (!found) {
        found = { id, name: name || id, wrote: 0, failing: null, flow: null, produces: null, consumes: null };
        entries.push(found);
      }
      index[flowKey(id)] = found;
      if (name) index[flowKey(name)] = found;
      return found;
    };
    for (const artifact of extras?.usedBy || []) entry(artifact.id, artifact.name);
    const looked = (detail?.messages || []).slice(0, writerLookup());
    for (const message of looked) {
      const writer = state.writers[message.mplId];
      if (writer?.flow) entry(writer.flow).wrote++;
    }
    const retry = detail?.mpl?.retry;
    if (retry?.IntegrationFlowName && retry.MessageGuid !== detail.messages?.[0]?.mplId) entry(retry.IntegrationFlowName).failing = retry;
    const queueName = queue.name.toLowerCase();
    for (const item of entries) {
      item.flow = extras?.flows?.[flowKey(item.id)] || null;
      const matching = (item.flow?.adapters || []).filter((adapter) => adapter.queue.toLowerCase() === queueName);
      item.consumes = matching.find((adapter) => adapter.role === "consumer") || null;
      item.produces = matching.find((adapter) => adapter.role === "producer") || null;
    }
    const producers = entries.filter((item) => item.produces || item.wrote);
    const consumers = entries.filter((item) => item.consumes || item.failing);
    return { entries, producers, consumers, others: entries.filter((item) => !producers.includes(item) && !consumers.includes(item)), looked: looked.length, total: detail?.messages?.length || 0 };
  }

  // concurrent processes that read a queue, per worker node. null if the adapter settings do not tell
  function queueConcurrency(queue, topology) {
    if (queue.exclusive === true) return 1;
    const settings = topology.consumers.map((item) => item.consumes);
    if (!settings.length || settings.some((adapter) => !adapter || !/^\d+$/.test(adapter.concurrency ?? ""))) return null;
    return settings.reduce((sum, adapter) => sum + Number(adapter.concurrency), 0);
  }

  // remembers since when a message is at the head of its exclusive queue. only a head that replaced another one
  // while this page was open gets a time: for the first one we see, the time it was stored is all we know
  function trackHeads(queues, details) {
    const now = Date.now();
    for (const queue of queues) {
      const detail = details[queue.name];
      if (queue.exclusive !== true || !detail?.messages) continue;
      const head = detail.messages[0];
      if (!head) {
        // the queue ran empty: whatever comes next is a new head
        state.headSeen[queue.name] = { jmsId: null, at: now, changed: true };
        continue;
      }
      const seen = state.headSeen[queue.name];
      if (!seen) state.headSeen[queue.name] = { jmsId: head.jmsId, at: now, changed: false };
      else if (seen.jmsId !== head.jmsId) state.headSeen[queue.name] = { jmsId: head.jmsId, at: now, changed: true };
      detail.headSince = state.headSeen[queue.name].changed ? Math.max(state.headSeen[queue.name].at, head.createdAt || 0) : null;
    }
  }

  async function fetchDetail(queue) {
    const detail = { messages: null, truncated: false, mpl: null, error: null, loadedAt: Date.now() };
    try {
      Object.assign(detail, await fetchMessages(queue));
      if (queue.exclusive === true && detail.messages.length) {
        // the error lookup is a bonus, the sequence is shown without it as well
        detail.mpl = await fetchMplInfo(detail.messages[0]).catch(() => null);
        await verifyConsumer(queue, detail);
      }
    } catch (error) {
      detail.error = error;
    }
    return detail;
  }

  // one flow run can write messages with the same correlation id into several queues. the failing consumer log
  // then matches the first message of each of them, but it blocks only the queue its flow reads. Where-Used
  // decides. without an answer the log counts: better one warning too many than a missed block
  async function verifyConsumer(queue, detail) {
    const retry = detail.mpl?.retry;
    if (!retry?.IntegrationFlowName) return;
    detail.usedBy = await fetchUsedBy(queue.name).catch(() => null);
    if (!detail.usedBy?.length) return;
    const reads = detail.usedBy.some((artifact) => sameArtifact(artifact.name, retry.IntegrationFlowName) || sameArtifact(artifact.id, retry.IntegrationFlowName));
    if (!reads) detail.mpl = { ...detail.mpl, retry: null, failed: null, unrelated: retry };
  }

  // ---------------------------------------------------------------- actions

  function monitorLink(messageGuid) {
    const filter = typeof cpihMonitorFilter === "function" ? cpihMonitorFilter(cpiData.runtimeLocationId, { identifier: messageGuid }) : encodeURIComponent(JSON.stringify({ identifier: messageGuid }));
    return "/" + (cpiData.urlExtension || "") + "shell/monitoring/Messages/" + filter;
  }

  // message monitor with the messages of one integration flow
  function flowLink(flowId) {
    const filter = { status: "ALL", packageId: "ALL", artifactIds: [flowId], type: "ALL", time: "PASTHOUR" };
    const encoded = typeof cpihMonitorFilter === "function" ? cpihMonitorFilter(cpiData.runtimeLocationId, filter) : encodeURIComponent(JSON.stringify(filter));
    return "/" + (cpiData.urlExtension || "") + "shell/monitoring/Messages/" + encoded;
  }

  async function deleteMessages(queue, messages, analysis) {
    const head = analysis.head;
    const includesHead = !!head && messages.some((message) => message.jmsId === head.jmsId);
    const content = el("div", {}, [
      el("p", { text: `Delete ${plural(messages.length, "message")} from queue ${queue.name}? The payload is lost, the message is not delivered.` }),
      queue.exclusive === true && includesHead && analysis.holding > 0
        ? el("p", { text: `This cancels the message at the head of the sequence. The ${plural(analysis.holding, "message")} on hold behind it will be processed in order afterwards.` })
        : null,
      queue.exclusive === true && !includesHead ? el("p", { text: "These messages are not at the head of the sequence. Deleting them leaves a gap in the order of the messages the receiver gets." }) : null,
      el(
        "ul",
        {},
        messages.slice(0, 8).map((message) => el("li", { class: cls("mono"), text: message.mplId || message.jmsId }))
      ),
      messages.length > 8 ? el("p", { text: `and ${messages.length - 8} more` }) : null,
    ]);
    const title = includesHead && queue.exclusive === true ? "Cancel blocking message?" : "Delete messages?";
    if (!(await cpihConfirm({ title, content, approveText: "Delete", denyText: "Keep" }))) return;

    let failed = 0;
    let lastStatus = 0;
    for (const message of messages) {
      try {
        await apiCall("DELETE", messagePath(message), { csrf: true });
        delete state.checked[message.jmsId];
      } catch (error) {
        failed++;
        lastStatus = error.status || 0;
      }
    }
    const done = messages.length - failed;
    if (failed) {
      const hint = lastStatus === 403 ? " Deleting needs the role PI_Administrator (Neo: AuthGroup.Administrator)." : "";
      showToast(`${done} deleted, ${failed} failed (HTTP ${lastStatus || "error"}).${hint}`, "JMS Queue Monitor", "error");
    } else {
      showToast(`${plural(done, "message")} deleted from ${queue.name}.`, "JMS Queue Monitor", "success");
    }
    await refresh();
  }

  function looksBinary(text) {
    const sample = text.substring(0, 4000);
    let odd = 0;
    for (let index = 0; index < sample.length; index++) {
      const code = sample.charCodeAt(index);
      if (code === 0xfffd || (code < 32 && code !== 9 && code !== 10 && code !== 13)) odd++;
    }
    return sample.length > 0 && odd / sample.length > 0.02;
  }

  // the stream of a queue message is a zip with body, headers.prop, properties.prop and attachments
  async function openPayload(message) {
    state.payload = { message, files: null, bytes: null, error: null, logs: null };
    render();
    const payload = state.payload;
    fetchMplInfo(message)
      .then((info) => (payload.logs = info?.logs || []))
      .catch(() => (payload.logs = []))
      .then(() => state.payload === payload && payload.files && render());
    try {
      const response = await fetch(absolutePath(apiBase() + messagePath(message) + "/$value"), { credentials: "include" });
      if (!response.ok) throw httpError(response, "Download");
      const bytes = await response.arrayBuffer();
      const view = new Uint8Array(bytes);
      const files = [];
      if (view[0] === 0x50 && view[1] === 0x4b && typeof JSZip !== "undefined") {
        const zip = await JSZip.loadAsync(bytes);
        for (const name of Object.keys(zip.files).sort()) {
          if (zip.files[name].dir) continue;
          files.push({ name, text: new TextDecoder().decode(await zip.files[name].async("uint8array")) });
        }
      } else {
        files.push({ name: "body", text: new TextDecoder().decode(view) });
      }
      if (state.payload?.message === message) Object.assign(state.payload, { files, bytes });
    } catch (error) {
      if (state.payload?.message === message) state.payload.error = error;
    }
    render();
  }

  function downloadPayload() {
    const payload = state.payload;
    if (!payload?.bytes) return;
    const link = el("a", { download: `${payload.message.queue}_${payload.message.mplId || "message"}.zip` });
    link.href = URL.createObjectURL(new Blob([payload.bytes], { type: "application/zip" }));
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 10000);
  }

  // ---------------------------------------------------------------- loading

  const monitorOpen = () => !!state.root && state.root.isConnected && !!state.root.closest(".visible");

  async function refresh() {
    const run = ++state.run;
    state.loading = true;
    render();
    try {
      const [overview, broker] = await Promise.all([fetchOverview(state.selected ? [state.selected] : []), fetchBroker()]);
      if (run !== state.run) return;
      state.queues = overview.queues;
      state.details = overview.details;
      state.broker = broker;
      state.loadError = null;
      state.loadedAt = Date.now();
      if (!state.queues.some((queue) => queue.name === state.selected)) state.selected = null;
      if (!state.selected) {
        const first = sortedQueues()[0];
        state.selected = first && first.analysis.state !== "empty" ? first.queue.name : null;
      }
      // the open queue may be one the overview does not load (non-exclusive, or picked while this ran)
      const open = state.queues.find((queue) => queue.name === state.selected);
      if (open && !state.details[open.name]) {
        const detail = await fetchDetail(open);
        if (run !== state.run) return;
        state.details[open.name] = detail;
        trackHeads([open], state.details);
      }
    } catch (error) {
      if (run !== state.run) return;
      state.loadError = error;
    }
    state.loading = false;
    render();
    loadSelectedExtras(run, true);
  }

  async function selectQueue(name) {
    state.selected = name;
    state.messageFilter = "";
    state.checked = {};
    state.payload = null;
    const queue = state.queues.find((entry) => entry.name === name);
    const run = state.run;
    if (queue && !state.details[name]) {
      render();
      const detail = await fetchDetail(queue);
      if (run !== state.run) return;
      state.details[name] = detail;
      trackHeads([queue], state.details);
    }
    render();
    loadSelectedExtras(run);
  }

  // error text of the blocking message and the flows that use the queue: only for the queue that is open.
  // on a reload the old values stay on screen until the new ones are there
  async function loadSelectedExtras(run, reload) {
    const name = state.selected;
    const queue = state.queues.find((entry) => entry.name === name);
    if (!queue || (state.extras[name] && !reload)) return;
    const detail = state.details[name];
    const analysis = analyze(queue, detail, state.stuckMinutes, Date.now());
    const previous = state.extras[name];
    const extras = { errorText: null, errorOf: analysis.blocker?.MessageGuid || null, usedBy: null, flows: { ...previous?.flows }, flowsLoaded: !!previous?.flowsLoaded, loaded: false };
    if (!previous) state.extras[name] = extras;
    const known = detail?.usedBy;
    const tasks = [(known ? Promise.resolve(known) : fetchUsedBy(name)).then((usedBy) => (extras.usedBy = usedBy)).catch(() => {}), fetchWriters(detail?.messages || []).catch(() => {})];
    if (extras.errorOf) {
      tasks.push(
        fetchErrorText(extras.errorOf)
          .then((text) => (extras.errorText = text))
          .catch(() => {})
      );
    }
    await Promise.all(tasks);
    extras.loaded = true;
    if (run !== state.run) return;
    state.extras[name] = extras;
    if (state.selected === name) render();

    // second step, the slower one: the JMS adapters of the flows found so far
    const flows = {};
    await mapLimit(buildTopology(queue, detail, extras).entries.slice(0, FLOW_LIMIT), PARALLEL_CALLS, async (item) => {
      let flow = await flowInfo(item.id);
      if (flow.error && item.name !== item.id) {
        const byName = await flowInfo(item.name);
        if (!byName.error) flow = byName;
      }
      flows[flowKey(item.id)] = flow;
    });
    extras.flows = flows;
    extras.flowsLoaded = true;
    if (run === state.run && state.selected === name) render();
  }

  function setAutoRefresh(seconds) {
    state.autoRefresh = seconds;
    if (state.timer) clearInterval(state.timer);
    state.timer = null;
    if (!seconds) return;
    state.timer = setInterval(() => {
      if (!monitorOpen()) return setAutoRefresh(0);
      if (!state.loading && !state.payload) refresh();
    }, seconds * 1000);
  }

  // ---------------------------------------------------------------- rendering

  function sortedQueues() {
    const now = Date.now();
    return state.queues
      .map((queue) => ({ queue, analysis: analyze(queue, state.details[queue.name], state.stuckMinutes, now) }))
      .sort((a, b) => STATE_ORDER.indexOf(a.analysis.state) - STATE_ORDER.indexOf(b.analysis.state) || b.queue.entries - a.queue.entries || a.queue.name.localeCompare(b.queue.name));
  }

  function render() {
    const root = state.root;
    if (!root) return;
    const scrolls = [...root.querySelectorAll("." + cls("scroll"))].map((node) => node.scrollTop);
    const rows = sortedQueues();
    root.querySelector("[data-part=status]").textContent = state.loading ? "Loading…" : state.loadedAt ? "Updated " + new Date(state.loadedAt).toLocaleTimeString() : "";
    root.querySelector("[data-part=tiles]").replaceChildren(...renderTiles(rows));
    root.querySelector("[data-part=queues]").replaceChildren(renderQueues(rows));
    root.querySelector("[data-part=detail]").replaceChildren(...renderDetail(rows));
    root.querySelectorAll("." + cls("scroll")).forEach((node, index) => (node.scrollTop = scrolls[index] || 0));
  }

  function renderTiles(rows) {
    const now = Date.now();
    const eoio = rows.filter((row) => row.queue.exclusive === true);
    const blocked = eoio.filter((row) => row.analysis.state === "blocked");
    const stalled = eoio.filter((row) => ["stuck", "stopped"].includes(row.analysis.state));
    const holding = blocked.concat(stalled).reduce((sum, row) => sum + row.analysis.holding, 0);
    const oldest = blocked.reduce((min, row) => Math.min(min, row.analysis.since || Infinity), Infinity);
    const tile = (label, value, kind, title) => el("div", { class: cls("tile", kind ? "tile_" + kind : ""), title }, [el("b", { text: String(value) }), el("span", { class: cls("muted"), text: label })]);
    const tiles = [
      tile("Queues", rows.length),
      tile("EOIO queues (exclusive)", eoio.length),
      tile("Blocked sequences", blocked.length, blocked.length ? "bad" : "", "Exclusive queues whose first message fails and is retried"),
      tile("Without progress", stalled.length, stalled.length ? "warn" : "", "Exclusive queues that are stopped or whose first message waits longer than the configured time"),
      tile("Messages on hold", holding, holding ? "warn" : "", "Messages waiting behind the first message of a blocked or stalled sequence"),
      tile("Longest block", Number.isFinite(oldest) ? formatDuration(now - oldest) : "–", Number.isFinite(oldest) ? "bad" : ""),
    ];
    const broker = state.broker;
    if (broker && toCount(broker.MaxCapacity) > 0) {
      const percent = Math.round((toCount(broker.Capacity) / toCount(broker.MaxCapacity)) * 100);
      tiles.push(tile("Broker capacity used", percent + " %", percent >= 95 ? "bad" : percent >= 80 ? "warn" : "", `${broker.QueueNumber ?? "?"} of ${broker.MaxQueueNumber ?? "?"} queues`));
    }
    return tiles;
  }

  function renderQueues(rows) {
    if (state.loadError) {
      const status = state.loadError.status;
      const hint = status === 403 || status === 401 ? "Your user needs a monitoring role for message queues." : "The tenant may have no JMS message broker (Enterprise Messaging), or the queue API is not available here.";
      return el("div", { class: cls("empty") }, [el("p", { text: `The queues could not be loaded (HTTP ${status || "error"}).` }), el("p", { text: hint })]);
    }
    const filter = state.queueFilter.trim().toLowerCase();
    const visible = rows.filter((row) => {
      if (filter && !row.queue.name.toLowerCase().includes(filter)) return false;
      if (state.onlyEoio && row.queue.exclusive !== true) return false;
      if (state.onlyProblems && !["blocked", "stuck", "stopped", "errors"].includes(row.analysis.state)) return false;
      return true;
    });
    if (!visible.length) return el("div", { class: cls("empty"), text: state.loading && !rows.length ? "Loading queues…" : rows.length ? "No queue matches the filter." : "No queues on this tenant." });
    const now = Date.now();
    const body = visible.map(({ queue, analysis }) =>
      el("tr", { class: queue.name === state.selected ? cls("selected") : "", tabindex: "0", onclick: () => selectQueue(queue.name), onkeydown: (event) => event.key === "Enter" && selectQueue(queue.name) }, [
        el("td", { class: cls("wrap") }, [el("div", { text: queue.name }), queue.exclusive === true ? chip("eoio", "EOIO") : null, queue.active === false ? chip("stopped", "Stopped") : null]),
        el("td", { class: cls("num"), text: String(queue.entries) }),
        el("td", {}, [chip(analysis.state, STATE_LABEL[analysis.state]), analysis.state === "blocked" && analysis.since ? el("div", { class: cls("muted"), text: "for " + formatDuration(now - analysis.since) }) : null]),
      ])
    );
    return el(
      "div",
      { class: cls("scroll") },
      el("table", { class: cls("table", "queues") }, [el("thead", {}, el("tr", {}, [el("th", { text: "Queue" }), el("th", { class: cls("num"), text: "Entries" }), el("th", { text: "Sequence" })])), el("tbody", {}, body)])
    );
  }

  function renderDetail(rows) {
    if (state.payload) return renderPayload();
    const row = rows.find((entry) => entry.queue.name === state.selected);
    if (!row) return [el("div", { class: cls("empty"), text: state.loadError ? "" : "Select a queue to see its messages in order." })];
    const { queue, analysis } = row;
    const detail = state.details[queue.name];
    const extras = state.extras[queue.name] || {};
    const topology = buildTopology(queue, detail, extras);
    const header = el("div", { class: cls("head") }, [
      el("strong", { class: "cpiHelper_copyable", text: queue.name }),
      queue.exclusive === true ? chip("eoio", "Exclusive (EOIO)") : queue.exclusive === false ? chip("", "Non-exclusive") : null,
      queue.active === false ? chip("stopped", "Stopped") : null,
      el("span", { class: cls("muted"), text: queue.entries === 1 ? "1 entry" : queue.entries + " entries" }),
      el("span", { class: cls("grow") }),
      el("a", { class: cls("link"), href: "/" + (cpiData.urlExtension || "") + "shell/monitoring/MessageQueues", target: "_blank", rel: "noopener", text: "Standard queue monitor" }),
    ]);
    if (!detail) return [header, el("div", { class: cls("empty"), text: "Loading messages…" })];
    if (detail.error) return [header, el("div", { class: cls("empty"), text: `The messages could not be loaded (HTTP ${detail.error.status || "error"}).` })];
    return [header, renderBanner(queue, analysis, detail, extras, topology), renderTopology(queue, detail, extras, topology), renderMessages(queue, analysis, detail)];
  }

  function renderFlowCard(item, role, queue, topology, extras) {
    const flow = item.flow;
    const deployment = flow?.deployment;
    const lines = [];
    const line = (text, muted) => lines.push(el("p", { class: muted ? cls("muted") : "", text }));
    if (role === "producer") {
      if (item.wrote) line(`Wrote ${item.wrote} of the ${topology.looked < topology.total ? "first " : ""}${plural(topology.looked, "message")} in the queue`);
      if (item.produces) line("JMS receiver adapter writes to this queue", !!item.wrote);
      else if (flow && !flow.error) line("No JMS receiver adapter with this queue name in the flow (dynamic name or another version)", true);
    } else {
      const adapter = item.consumes;
      if (item.failing) line("Fails on the first message and retries it");
      if (adapter && queue.exclusive === true) line("One consumer, messages in order (exclusive queue)");
      else if (adapter) line(adapter.concurrency ? `Concurrent processes: ${adapter.concurrency} per worker node` : "Concurrent processes: not found in the adapter settings");
      if (adapter?.retryInterval) {
        const growth = adapter.exponentialBackoff ? `, doubled each time up to ${adapter.maxRetryInterval || "?"} min` : "";
        line(`Retry every ${adapter.retryInterval} min${growth}${adapter.deadLetterQueue ? " · dead-letter queue on" : ""}`, true);
      }
      if (!adapter && flow && !flow.error) line("No JMS sender adapter with this queue name in the flow (another adapter or another version)", true);
    }
    if (flow?.error) line(`Adapter settings not readable${flow.error.status ? ` (HTTP ${flow.error.status})` : ""}`, true);
    else if (!flow) line(extras.flowsLoaded ? "Adapter settings not read" : "Reading adapter settings…", true);
    if (deployment?.version && flow.designVersion && deployment.version !== flow.designVersion) line(`Deployed version ${deployment.version}, settings shown are from ${flow.designVersion}`, true);
    const status = deployment === null ? chip("blocked", "Not deployed") : deployment?.status === "STARTED" ? chip("ok", "Started") : deployment?.status ? chip("stuck", deployment.status) : null;
    return el("div", { class: cls("card"), "data-flow": item.id, "data-role": role }, [
      el("div", { class: cls("card_title") }, [el("a", { class: cls("link"), href: flowLink(item.id), target: "_blank", rel: "noopener", title: "Messages of this integration flow in the message monitor", text: item.name }), status]),
      ...lines,
    ]);
  }

  // producers -> queue -> consumers, like sender and receiver of a queue in the PI/PO monitor
  function renderTopology(queue, detail, extras, topology) {
    const loading = !extras.loaded || !extras.flowsLoaded;
    const none = (text) => el("div", { class: cls("card", "card_none"), text });
    const lane = (title, role, items, emptyText) =>
      el("div", { class: cls("lane"), "data-lane": role }, [el("h5", { text: title }), ...(items.length ? items.map((item) => renderFlowCard(item, role, queue, topology, extras)) : [none(loading ? "Looking…" : emptyText)])]);
    const concurrency = queueConcurrency(queue, topology);
    const reads =
      queue.exclusive === true
        ? [el("p", { class: cls("big"), text: "1 consumer" }), el("p", { class: cls("muted"), text: "Exclusive: one message after the other, in order" })]
        : [
            el("p", { class: cls("big"), "data-part": "concurrency", text: concurrency === null ? "–" : plural(concurrency, "concurrent process").replace(/processs$/, "processes") }),
            el("p", { class: cls("muted"), text: concurrency === null ? (loading ? "Reading adapter settings…" : "Number of concurrent processes not found") : "per worker node, read in parallel without order" }),
          ];
    const queueCard = el("div", { class: cls("lane") }, [
      el("h5", { text: "Queue" }),
      el("div", { class: cls("card", "card_queue") }, [el("div", { class: cls("card_title"), text: queue.entries === 1 ? "1 entry" : queue.entries + " entries" }), ...reads]),
    ]);
    const notes = [];
    const unreadable = loading ? [] : topology.others.filter((item) => item.flow?.error);
    const unmatched = loading ? [] : topology.others.filter((item) => !item.flow?.error);
    if (unreadable.length)
      notes.push(`Uses this queue, but its adapter settings are not readable: ${unreadable.map((item) => item.name + (item.flow.error.status ? ` (HTTP ${item.flow.error.status})` : "")).join(", ")}. It can be a producer or the consumer.`);
    if (unmatched.length) notes.push(`Also uses this queue, role not found: ${unmatched.map((item) => item.name).join(", ")}. Adapters like XI, AS2 or AS4 keep their messages in queues of their own, and a queue name can be set at runtime.`);
    if (topology.entries.length > FLOW_LIMIT) notes.push(`Adapter settings were read for the first ${FLOW_LIMIT} integration flows only.`);
    notes.push("Producers: message processing logs of the stored messages. Consumers and adapter settings: JMS adapters in the design-time version of the integration flows.");
    return el("div", { class: cls("section"), "data-part": "topology" }, [
      el("div", { class: cls("topology") }, [
        lane(
          "Producers",
          "producer",
          topology.producers,
          topology.total
            ? "No producer found: no message processing log for the stored messages and no JMS receiver adapter with this queue name."
            : "No producer found. The queue is empty and no flow that uses it has a JMS receiver adapter with this queue name."
        ),
        el("div", { class: cls("arrow"), "aria-hidden": "true", text: "→" }),
        queueCard,
        el("div", { class: cls("arrow"), "aria-hidden": "true", text: "→" }),
        lane("Consumers", "consumer", topology.consumers, "No consumer found: no flow that uses this queue has a JMS sender adapter with this queue name."),
      ]),
      ...notes.map((text) => el("p", { class: cls("muted"), text })),
    ]);
  }

  function renderBanner(queue, analysis, detail, extras, topology) {
    const now = Date.now();
    const head = analysis.head;
    const lines = [];
    const actions = [];
    if (analysis.state === "empty") {
      lines.push(el("p", { text: "The queue is empty." }));
    } else if (queue.exclusive !== true) {
      const concurrency = queueConcurrency(queue, topology);
      const parallel = concurrency === null ? "A non-exclusive queue can be read by several processes in parallel" : `This queue is read by ${concurrency === 1 ? "1 process" : concurrency + " concurrent processes"} per worker node`;
      lines.push(el("p", { text: `${plural(detail.messages.length, "message")}, ${analysis.failed} failed, ${analysis.overdue} overdue. ${parallel}, the order of the messages is not kept.` }));
    } else if (analysis.state === "blocked") {
      const blocker = analysis.blocker;
      lines.push(el("p", {}, [el("b", { text: "Sequence blocked. " }), `The first message fails and is retried${analysis.since ? " for " + formatDuration(now - analysis.since) : ""}. ${plural(analysis.holding, "message")} on hold behind it.`]));
      const facts = [
        blocker?.IntegrationFlowName ? "Integration flow: " + blocker.IntegrationFlowName : null,
        blocker?.Status ? "Log status: " + blocker.Status : null,
        head.retryCount ? "Retries: " + head.retryCount : null,
        head.nextRetry ? "Next retry: " + formatTime(head.nextRetry) : null,
      ];
      if (facts.some(Boolean)) lines.push(el("p", { class: cls("muted"), text: facts.filter(Boolean).join(" · ") }));
      const errorText = extras.errorOf === blocker?.MessageGuid ? extras.errorText : null;
      if (errorText) lines.push(el("pre", { text: errorText.length > 4000 ? errorText.substring(0, 4000) + "…" : errorText }));
      else if (blocker && extras.loaded && extras.errorOf === blocker.MessageGuid) lines.push(el("p", { class: cls("muted"), text: "No error text in the message processing log." }));
      const logId = blocker?.MessageGuid || head.mplId;
      if (logId) actions.push(el("a", { class: "ui mini button", href: monitorLink(logId), target: "_blank", rel: "noopener", text: "Open in message monitor" }));
      actions.push(button("View payload", () => openPayload(head)));
      actions.push(button("Cancel blocking message…", () => deleteMessages(queue, [head], analysis), { class: "negative", title: "Deletes the first message from the queue so that the messages behind it continue" }));
    } else if (analysis.state === "stopped") {
      lines.push(el("p", {}, [el("b", { text: "Queue stopped. " }), `No message is consumed until the queue is started again in the standard queue monitor. ${plural(detail.messages.length, "message")} waiting.`]));
    } else if (analysis.state === "stuck") {
      lines.push(
        el("p", {}, [
          el("b", { text: "No progress. " }),
          `The first message waits for ${formatDuration(now - analysis.since)} and no failing message processing log was found. Check that the integration flow that reads this queue is deployed and started. ${plural(analysis.holding, "message")} behind it.`,
        ])
      );
      const down = topology.consumers.filter((item) => item.flow && (item.flow.deployment === null || (item.flow.deployment && item.flow.deployment.status !== "STARTED")));
      if (down.length) lines.push(el("p", {}, [el("b", { text: "Consumer not running: " }), down.map((item) => `${item.name} (${item.flow.deployment === null ? "not deployed" : item.flow.deployment.status})`).join(", ") + "."]));
      else if (extras.loaded && extras.flowsLoaded && !topology.consumers.length) lines.push(el("p", { text: "No integration flow with a JMS sender adapter for this queue was found." }));
      if (head.mplId) actions.push(el("a", { class: "ui mini button", href: monitorLink(head.mplId), target: "_blank", rel: "noopener", text: "Open in message monitor" }));
      actions.push(button("View payload", () => openPayload(head)));
    } else {
      lines.push(el("p", { text: `The sequence is processed in order. ${plural(detail.messages.length, "message")} in the queue.` }));
    }
    if (queue.exclusive === true && detail.mpl?.unrelated && analysis.state !== "blocked") {
      lines.push(el("p", { class: cls("muted"), text: `A log with the same correlation ID is in status RETRY in ${detail.mpl.unrelated.IntegrationFlowName}. That flow does not use this queue, so it is not counted as blocking it.` }));
    }
    if (detail.truncated) lines.push(el("p", { class: cls("muted"), text: `Only ${detail.messages.length} of ${queue.entries} messages were returned by the tenant. The first message shown may not be the first of the queue.` }));
    const kind = queue.exclusive === true || analysis.state === "errors" ? analysis.state : "";
    return el("div", { class: cls("banner", kind ? "banner_" + kind : "") }, [...lines, actions.length ? el("div", { class: cls("actions") }, actions) : null]);
  }

  function renderMessages(queue, analysis, detail) {
    const now = Date.now();
    const filter = state.messageFilter.trim().toLowerCase();
    const numbered = detail.messages.map((message, position) => ({ message, position }));
    const matching = filter
      ? numbered.filter(({ message }) =>
          [message.jmsId, message.mplId, state.writers[message.mplId]?.flow || "", message.sender, message.receiver, message.applicationId, message.messageType, message.correlationId, message.customStatus].some((value) =>
            String(value).toLowerCase().includes(filter)
          )
        )
      : numbered;
    const shown = matching.slice(0, MAX_ROWS);
    const selected = detail.messages.filter((message) => state.checked[message.jmsId]);
    const exclusive = queue.exclusive === true;

    const toolbar = el("div", { class: cls("bar") + " " + cls("section") }, [
      el("input", {
        class: cls("field"),
        type: "search",
        placeholder: "Filter messages (ID, producer, sender, …)",
        value: state.messageFilter,
        "data-focus": "messageFilter",
        oninput: (event) => {
          state.messageFilter = event.target.value;
          render();
          const input = state.root.querySelector("[data-focus=messageFilter]");
          input.focus();
          input.setSelectionRange(input.value.length, input.value.length);
        },
      }),
      el("span", { class: cls("muted"), text: matching.length === detail.messages.length ? plural(detail.messages.length, "message") : `${matching.length} of ${detail.messages.length} messages` }),
      el("span", { class: cls("grow") }),
      button(`Delete selected (${selected.length})…`, () => deleteMessages(queue, selected, analysis), { class: "negative", disabled: !selected.length }),
    ]);
    if (!detail.messages.length) return el("div", {}, [el("div", { class: cls("empty"), text: "No messages in this queue." })]);

    const headers = ["", exclusive ? "Pos." : "#", "Status", "Message ID", "Produced by", "JMS message ID", "In queue since", "Waiting", "Retries", "Next retry", "Due at", "Sender", "Receiver", "Application ID", "Type", "Correlation ID", ""];
    const body = shown.map(({ message, position }) => {
      const status = messageStatus(message, position, queue, analysis, now);
      const overdue = message.overdueAt && message.overdueAt < now && status !== "overdue";
      return el("tr", { class: exclusive && position === 0 ? cls("row_head") : "" }, [
        el(
          "td",
          {},
          el("input", { type: "checkbox", "aria-label": "Select message", checked: !!state.checked[message.jmsId], onchange: (event) => (event.target.checked ? (state.checked[message.jmsId] = true) : delete state.checked[message.jmsId], render()) })
        ),
        el("td", { class: cls("num"), text: String(position + 1) }),
        el("td", {}, [chip(status, MESSAGE_LABEL[status]), overdue ? chip("overdue", "Overdue") : null]),
        el("td", { class: cls("mono") }, message.mplId ? el("a", { class: cls("link"), href: monitorLink(message.mplId), target: "_blank", rel: "noopener", title: "Open the message processing log", text: message.mplId }) : ""),
        el("td", { title: "Integration flow that wrote the message to the queue", text: state.writers[message.mplId]?.flow || "" }),
        el("td", { class: cls("mono"), title: message.jmsId }, el("span", { class: "cpiHelper_copyable " + cls("clip"), text: message.jmsId })),
        el("td", { text: formatTime(message.createdAt) }),
        el("td", { text: message.createdAt ? formatDuration(now - message.createdAt) : "" }),
        el("td", { class: cls("num"), text: message.retryCount ? String(message.retryCount) : "" }),
        el("td", { text: formatTime(message.nextRetry) }),
        el("td", { text: formatTime(message.overdueAt) }),
        el("td", { text: message.sender }),
        el("td", { text: message.receiver }),
        el("td", { text: message.applicationId }),
        el("td", { text: message.messageType }),
        el("td", { class: cls("mono"), text: message.correlationId }),
        el(
          "td",
          {},
          button("Payload", () => openPayload(message), { class: "basic", title: "Show body, headers and properties of the stored message" })
        ),
      ]);
    });
    const table = el("table", { class: cls("table") }, [
      el(
        "thead",
        {},
        el(
          "tr",
          {},
          headers.map((label, index) => el("th", { class: [1, 8].includes(index) ? cls("num") : "", text: label }))
        )
      ),
      el("tbody", {}, body),
    ]);
    return el("div", {}, [
      toolbar,
      el("div", { class: cls("scroll") }, table),
      matching.length > shown.length ? el("p", { class: cls("muted") + " " + cls("section"), text: `Showing the first ${shown.length} messages. Use the filter to narrow the list.` }) : null,
    ]);
  }

  function renderPayload() {
    const payload = state.payload;
    const message = payload.message;
    const header = el("div", { class: cls("head") }, [
      button("← Back to queue", () => ((state.payload = null), render())),
      el("strong", { text: "Stored message" }),
      el("span", { class: cls("mono") + " " + cls("muted"), text: message.mplId || shortId(message.jmsId) }),
      el("span", { class: cls("grow") }),
      button("Download zip", downloadPayload, { disabled: !payload.bytes }),
    ]);
    if (payload.error) return [header, el("div", { class: cls("empty"), text: `The message could not be downloaded (HTTP ${payload.error.status || "error"}).` })];
    if (!payload.files) return [header, el("div", { class: cls("empty"), text: "Loading message…" })];
    const path = renderPath(payload);
    if (!payload.files.length) return [header, path, el("div", { class: cls("empty"), text: "The stored message has no content." })];
    const sections = payload.files.map((file, index) => {
      let content;
      if (looksBinary(file.text)) content = el("p", { class: cls("muted"), text: "Binary content, use Download zip." });
      else if (/\.prop(erties)?$/i.test(file.name)) content = el("pre", { class: cls("pre"), text: file.text });
      else if (typeof formatTrace === "function" && file.text) content = formatTrace(file.text, `${PREFIX}_payload_${index}`, null, file.name.replace(/[^\w.-]+/g, "_"));
      else content = el("pre", { class: cls("pre"), text: file.text });
      return el("div", { class: cls("section") }, [el("h5", { text: file.name }), content]);
    });
    return [header, path, ...sections];
  }

  // the way of one message: the log of the flow that wrote it to the queue and the logs of the flows that took it
  // from there. they share the correlation id
  function renderPath(payload) {
    const message = payload.message;
    const title = el("h5", { text: "Message path" });
    if (!payload.logs) return el("div", { class: cls("section"), "data-part": "path" }, [title, el("p", { class: cls("muted"), text: "Loading message processing logs…" })]);
    if (!payload.logs.length) return el("div", { class: cls("section"), "data-part": "path" }, [title, el("p", { class: cls("muted"), text: "No message processing log found for this message. Logs are deleted after their retention time." })]);
    const queue = state.queues.find((entry) => entry.name === message.queue);
    const consumers = queue ? buildTopology(queue, state.details[queue.name], state.extras[queue.name]).consumers : [];
    const written = toTime(payload.logs.find((log) => log.MessageGuid === message.mplId)?.LogStart) || message.createdAt || 0;
    const role = (log) => {
      if (log.MessageGuid === message.mplId) return chip("eoio", "Producer");
      if (consumers.some((item) => sameArtifact(item.id, log.IntegrationFlowName) || sameArtifact(item.name, log.IntegrationFlowName))) return chip("eoio", "Consumer");
      return chip("", (toTime(log.LogStart) || 0) >= written ? "After the queue" : "Before the queue");
    };
    const status = (log) => chip({ COMPLETED: "ok", FAILED: "failed", RETRY: "blocked", ESCALATED: "stuck", PROCESSING: "processing" }[log.Status] || "", log.Status || "?");
    const rows = [...payload.logs]
      .sort((a, b) => (toTime(a.LogStart) || 0) - (toTime(b.LogStart) || 0))
      .map((log) =>
        el("tr", {}, [
          el("td", {}, role(log)),
          el("td", { text: log.IntegrationFlowName || "" }),
          el("td", {}, status(log)),
          el("td", { text: formatTime(toTime(log.LogStart)) }),
          el("td", { text: formatTime(toTime(log.LogEnd)) }),
          el("td", { class: cls("mono") }, el("a", { class: cls("link"), href: monitorLink(log.MessageGuid), target: "_blank", rel: "noopener", title: "Open the message processing log", text: log.MessageGuid })),
        ])
      );
    const head = ["Role", "Integration flow", "Log status", "Start", "End", "Message ID"].map((label) => el("th", { text: label }));
    return el("div", { class: cls("section"), "data-part": "path" }, [
      title,
      el("div", { class: cls("scroll") }, el("table", { class: cls("table") }, [el("thead", {}, el("tr", {}, head)), el("tbody", {}, rows)])),
      el("p", { class: cls("muted"), text: "Message processing logs with the correlation ID of this message. A consumer log appears once the consuming flow has picked the message up." }),
    ]);
  }

  function ensureStyles() {
    if (document.getElementById(PREFIX + "_styles")) return;
    document.head.appendChild(el("style", { id: PREFIX + "_styles", text: CSS }));
  }

  function buildRoot() {
    const checkbox = (label, key) =>
      el("label", {}, [
        el("input", {
          type: "checkbox",
          checked: state[key],
          onchange: (event) => {
            state[key] = event.target.checked;
            render();
          },
        }),
        label,
      ]);
    const interval = el(
      "select",
      { class: cls("field"), style: "min-width: 0", "aria-label": "Auto refresh", onchange: (event) => setAutoRefresh(Number(event.target.value)) },
      [
        [0, "Auto refresh off"],
        [30, "Every 30 s"],
        [60, "Every minute"],
        [300, "Every 5 minutes"],
      ].map(([value, label]) => el("option", { value: String(value), text: label }))
    );
    return el("div", { class: PREFIX }, [
      el("div", { class: cls("bar") }, [
        el("input", {
          class: cls("field"),
          type: "search",
          placeholder: "Filter queues",
          oninput: (event) => {
            state.queueFilter = event.target.value;
            render();
          },
        }),
        checkbox("EOIO queues only", "onlyEoio"),
        checkbox("Problems only", "onlyProblems"),
        el("span", { class: cls("grow") }),
        el("span", { class: cls("muted"), "data-part": "status" }),
        interval,
        button("Refresh", () => refresh(), { class: "primary" }),
      ]),
      el("div", { class: cls("tiles"), "data-part": "tiles" }),
      el("div", { class: cls("layout") }, [el("div", { class: cls("pane") }, [el("h4", { text: "Queues" }), el("div", { "data-part": "queues" })]), el("div", { class: cls("pane"), "data-part": "detail" })]),
    ]);
  }

  function readSettings(settings) {
    const minutes = Number(settings?.[PLUGIN_ID + "---stuckMinutes"]);
    state.stuckMinutes = Number.isFinite(minutes) && minutes > 0 ? minutes : DEFAULT_STUCK_MINUTES;
    const notify = Number(settings?.[PLUGIN_ID + "---notify"]);
    return { notifyMinutes: Number.isFinite(notify) && notify > 0 ? notify : 0 };
  }

  async function openMonitor(pluginHelper, settings) {
    readSettings(settings);
    ensureStyles();
    setAutoRefresh(0);
    Object.assign(state, { queueFilter: "", messageFilter: "", onlyEoio: false, onlyProblems: false, checked: {}, payload: null, loadError: null });
    state.root = buildRoot();
    await pluginHelper.functions.popup(state.root, "JMS Queue Monitor", { fullscreen: true, onclose: () => setAutoRefresh(0) });
    await refresh();
  }

  // optional: looks for newly blocked EOIO queues while the monitor is closed and shows one toast per blocking message
  async function backgroundCheck(settings) {
    const { notifyMinutes } = readSettings(settings);
    if (!notifyMinutes || state.backgroundRunning || monitorOpen()) return;
    if (Date.now() - state.lastBackgroundCheck < notifyMinutes * 60000) return;
    state.lastBackgroundCheck = Date.now();
    state.backgroundRunning = true;
    try {
      const { queues, details } = await fetchOverview([]);
      const now = Date.now();
      const blocked = queues.map((queue) => ({ queue, analysis: analyze(queue, details[queue.name], state.stuckMinutes, now) })).filter((row) => row.analysis.state === "blocked");
      const fresh = blocked.filter((row) => state.notified[row.queue.name] !== row.analysis.head.jmsId);
      state.notified = Object.fromEntries(blocked.map((row) => [row.queue.name, row.analysis.head.jmsId]));
      if (fresh.length) {
        const names = fresh.slice(0, 3).map((row) => `${row.queue.name} (${row.analysis.holding} on hold)`);
        showToast(names.join(", ") + (fresh.length > 3 ? ` and ${fresh.length - 3} more` : ""), `${plural(fresh.length, "EOIO queue")} blocked`, "warning");
      }
    } catch (error) {
      log.debug("jmsQueueMonitor: background check failed", error);
    } finally {
      state.backgroundRunning = false;
    }
  }

  const plugin = {
    metadataVersion: "1.0.0",
    id: "jmsQueueMonitor",
    name: "JMS Queue Monitor (EOIO)",
    version: "1.1.0",
    author: "TODO: your name", // TODO before a pull request: author and contact of the plugin
    email: "TODO: your email",
    website: "https://github.com/dbeck121/CPI-Helper-Chrome-Extension",
    description:
      "JMS queues with a focus on exactly once in order (exclusive queues), like the EOIO sequences of the SAP PI/PO message monitor: which queues are blocked, the blocking message with its error, the messages on hold behind it and the stored payload. Shows for a queue which integration flows produce its messages and which consume them, with the number of concurrent processes of the JMS sender adapter. Cancels the blocking message so that the sequence continues (asks first, needs the administrator role). Only calls the tenant that is open.",
    settings: {
      stuckMinutes: { text: "No progress after (minutes)", type: "textinput", scope: "browser", placeholder: "15" },
      notify: {
        text: "Notify about blocked EOIO queues",
        type: "select",
        scope: "browser",
        options: [
          { value: "0", label: "Off", default: true },
          { value: "5", label: "Every 5 minutes" },
          { value: "15", label: "Every 15 minutes" },
          { value: "60", label: "Every hour" },
        ],
      },
    },
    toolbarButton: {
      title: "JMS Queues (EOIO)",
      icon: { type: "text", text: "JMS" },
      globalToolbar: true,
      onClick: async (pluginHelper, settings) => {
        await openMonitor(pluginHelper, settings);
      },
    },
    heartbeat: async (pluginHelper, settings) => {
      await backgroundCheck(settings);
    },
  };

  pluginList.push(plugin);
})();
