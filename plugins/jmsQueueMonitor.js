// JMS Queue Monitor (EOIO)
// Shows exclusive JMS queues like the EOIO sequences of the PI/PO message monitor: which queue is blocked, by which
// message and why, how many messages wait behind it, who produces and who consumes the queue.
// Only calls the OData API of the tenant that is open. Nothing is stored.
(() => {
  const PLUGIN_ID = "jmsQueueMonitor";
  const PREFIX = "jmsQueueMonitor";
  const MAX_MESSAGES = 2000; // messages loaded per queue
  const MAX_PAGES = 20; // server side pages followed per queue
  const MAX_ROWS = 500; // rows rendered in the message table
  const MESSAGES_TIMEOUT = 30000; // ms one request for the messages of a queue may take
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
    api: null,
    messageTop: true,
    queueBase: null,
    root: null,
    queues: [],
    details: {},
    extras: {},
    flows: {},
    writers: {},
    writersOneByOne: false,
    contentApi: null,
    broker: null,
    selected: null,
    queueFilter: "",
    messageFilter: "",
    onlyEoio: false,
    onlyProblems: false,
    checked: {},
    loading: false,
    loadError: null,
    loadedAt: 0,
    run: 0,
    timer: null,
    autoRefresh: 0,
    stuckMinutes: DEFAULT_STUCK_MINUTES,
    payload: null,
    lastBackgroundCheck: 0,
    backgroundRunning: false,
    notified: {},
    headSeen: {},
  };

  const CSS = `
    .${PREFIX}_bar { display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem 1rem; }
    .${PREFIX}_grow { flex: 1; }
    .${PREFIX}_tiles { display: flex; flex-wrap: wrap; gap: 0.5rem; margin: 0.75rem 0; }
    .${PREFIX}_tiles > .message { flex: 1 1 9rem; margin: 0; }
    .${PREFIX}_layout { display: grid; grid-template-columns: minmax(18rem, 30%) 1fr; gap: 1rem; align-items: start; }
    .${PREFIX}_layout > .segment { margin: 0; min-width: 0; }
    .${PREFIX}_topology { display: grid; grid-template-columns: 1fr auto 1fr auto 1fr; gap: 0.75rem; margin: 1rem 0 0.5rem; }
    .${PREFIX}_topology .segment, .${PREFIX}_topology .message { margin: 0.35rem 0 0; }
    .${PREFIX} .ui.table td, .${PREFIX} .ui.table th { white-space: nowrap; }
    .${PREFIX} .ui.table td.${PREFIX}_wrap { white-space: normal; word-break: break-all; }
    .${PREFIX}_queues tr { cursor: pointer; }
    .${PREFIX}_muted { color: var(--cpih-text-muted); }
    .${PREFIX}_mono { font-family: var(--cpih-mono); font-size: 0.8rem; }
    .${PREFIX}_clip { display: inline-block; max-width: 13rem; overflow: hidden; text-overflow: ellipsis; vertical-align: bottom; }
    .${PREFIX}_pre { max-height: 11rem; overflow: auto; white-space: pre-wrap; word-break: break-word; font-family: var(--cpih-mono); font-size: 0.8rem; }
  `;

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

  // look and feel come from the shared styles of the extension: ui table / label / message / segment, td.negative ...
  const TONE = {
    blocked: "negative",
    blocking: "negative",
    failed: "negative",
    errors: "negative",
    loaderror: "negative",
    FAILED: "negative",
    RETRY: "negative",
    stuck: "warning",
    stopped: "warning",
    overdue: "warning",
    ESCALATED: "warning",
    ok: "positive",
    processing: "positive",
    COMPLETED: "positive",
  };
  const BOX = { negative: "red", warning: "orange", positive: "green" };
  const cls = (name) => `${PREFIX}_${name}`;
  const label = (text, color = "basic") => el("span", { class: `ui mini ${color} label`, text });
  const note = (text) => el("p", { class: cls("muted"), text });
  const box = (kind, children, props) => el("div", { ...props, class: `ui ${BOX[TONE[kind]] || ""} message` }, children);
  const link = (text, href, title) => el("a", { href, target: "_blank", rel: "noopener", title, text });
  const button = (text, onclick, extra) => el("button", { type: "button", class: "ui mini button " + (extra?.class || ""), title: extra?.title, disabled: extra?.disabled, onclick, text });
  const table = (headers, rows, extra = "") =>
    el(
      "div",
      { class: "ui basic scrolling segment" },
      el("table", { class: "ui compact table " + extra }, [
        el(
          "thead",
          {},
          el(
            "tr",
            {},
            headers.map((text) => el("th", { text }))
          )
        ),
        el("tbody", {}, rows),
      ])
    );

  function toBool(value) {
    if (value === true || value === 1 || value === "1" || value === "true") return true;
    if (value === false || value === 0 || value === "0" || value === "false") return false;
    return null;
  }

  function toCount(value) {
    const number = Number(value);
    return Number.isFinite(number) ? number : 0;
  }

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

  const apiBase = () => "/" + (cpiData.urlExtension || "") + (cpiData.runtimePathExtension || "") + "odata/api/v1/";
  const odataKey = (value) => encodeURIComponent(String(value).replace(/'/g, "''"));
  const odataString = (value) => encodeURIComponent("'" + String(value).replace(/'/g, "''") + "'");

  function httpError(response, what) {
    const status = response?.status || 0;
    const error = new Error(`${what} failed (HTTP ${status || "error"})`);
    error.status = status;
    return error;
  }

  // silent calls: the plugin shows its own errors. with a timeout the request can be given up (fetch + abort)
  async function apiCall(method, path, { accept = "application/json", csrf = false, base = apiBase(), timeout = 0 } = {}) {
    const what = method + " " + path.split("?")[0];
    if (timeout) {
      const control = new AbortController();
      const timer = setTimeout(() => control.abort(), timeout);
      try {
        const answer = await fetch(absolutePath(base + path), { credentials: "include", headers: { Accept: accept }, signal: control.signal });
        if (!answer.ok) throw httpError(answer, what);
        return await answer.text();
      } catch (error) {
        if (error.name !== "AbortError") throw error;
        const late = new Error(`${what} gave no answer within ${Math.round(timeout / 1000)} s`);
        late.timeout = true;
        throw late;
      } finally {
        clearTimeout(timer);
      }
    }
    const response = await makeCallPromiseV2(method, base + path, false, accept, null, csrf, null, false);
    if (!response || !response.successful) throw httpError(response, what);
    return response.responseText;
  }

  const apiBases = () => [...new Set([apiBase(), "/api/v1/"])];
  const queueBase = () => state.queueBase || apiBase();

  function odataRows(text) {
    const data = JSON.parse(text).d;
    if (Array.isArray(data)) return { rows: data, next: null };
    if (Array.isArray(data?.results)) return { rows: data.results, next: data.__next || null };
    return { rows: data ? [data] : [], next: null };
  }

  async function odataList(path, maxRows, base, timeout) {
    const separator = path.includes("?") ? "&" : "?";
    let rows = [];
    let token = "";
    let truncated = false;
    for (let page = 0; page < MAX_PAGES; page++) {
      const result = odataRows(await apiCall("GET", path + separator + "$format=json" + token, { base, timeout }));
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

  // newer tenants offer MessagingQueues, older ones Queues, under /odata/api/v1 or /api/v1. the first that answers is kept
  async function fetchQueues() {
    const sources = { messaging: "MessagingQueues", legacy: "Queues" };
    const candidates = apiBases().flatMap((base) => ["messaging", "legacy"].map((api) => ({ api, base })));
    const known = candidates.findIndex((candidate) => candidate.api === state.api && candidate.base === state.queueBase);
    if (known > 0) candidates.unshift(candidates.splice(known, 1)[0]);
    const attempts = [];
    for (const { api, base } of candidates) {
      try {
        const { rows } = await odataList(sources[api], 5000, base);
        state.api = api;
        state.queueBase = base;
        return rows.map(normalizeQueue).filter((queue) => queue.name);
      } catch (error) {
        attempts.push({ url: base + sources[api], status: error.status || 0, text: error.status ? "" : String(error.message || error) });
      }
    }
    const statuses = attempts.map((attempt) => attempt.status);
    const error = new Error("The queues could not be loaded");
    error.status = statuses.find((status) => status === 401 || status === 403) || statuses.find((status) => status && status !== 404) || statuses[0] || 0;
    error.attempts = attempts;
    throw error;
  }

  // $top: a blocked EOIO queue can hold hundreds of thousands of messages. sorted by the time they were stored
  async function fetchMessages(queue) {
    const path = state.api === "legacy" ? `Queues('${odataKey(queue.name)}')/Messages` : `MessagingQueues('${odataKey(queue.name)}')/MessagingMessages`;
    const withTop = state.messageTop;
    let list;
    try {
      list = await odataList(path + (withTop ? "?$top=" + MAX_MESSAGES : ""), MAX_MESSAGES, queueBase(), MESSAGES_TIMEOUT);
    } catch (error) {
      if (!withTop || error.timeout || ![400, 405, 501].includes(error.status)) throw error;
      state.messageTop = false;
      list = await odataList(path, MAX_MESSAGES, queueBase(), MESSAGES_TIMEOUT);
    }
    const { rows, truncated } = list;
    const messages = rows.map((row) => normalizeMessage(row, queue.name, state.api)).filter((message) => message.jmsId);
    messages.forEach((message, index) => (message.index = index));
    messages.sort((a, b) => (a.createdAt ?? Infinity) - (b.createdAt ?? Infinity) || a.index - b.index);
    const missing = queue.entries - messages.length;
    return { messages, truncated: truncated || missing > Math.max(2, queue.entries * 0.05) };
  }

  const messagePath = (message) =>
    message.api === "legacy"
      ? `JmsMessages(Msgid='${odataKey(message.jmsId)}',Name='${odataKey(message.queue)}',Failed=${message.failed ? "true" : "false"})`
      : `MessagingMessages(jmsMessageId='${odataKey(message.jmsId)}',queueName='${odataKey(message.queue)}')`;

  // the log stored with a queue message is the one of the flow that wrote it, the consumer logs share its correlation id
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

  async function firstBase(call) {
    const bases = [queueBase(), ...apiBases().filter((base) => base !== queueBase())];
    let first = null;
    for (const base of bases) {
      try {
        return await call(base);
      } catch (error) {
        first = first || error;
      }
    }
    throw first;
  }

  async function fetchUsedBy(queueName) {
    const { rows } = await firstBase((base) => odataList(`Queues('${odataKey(queueName)}')/Artifacts`, 200, base));
    return rows.map((row) => ({ name: row.Name || row.Id || "", id: row.Id || row.Name || "" })).filter((artifact) => artifact.name);
  }

  const writerLookup = () => (state.writersOneByOne ? WRITER_LOOKUP_SINGLE : WRITER_LOOKUP);

  // producer of a message = flow of its message processing log. asked in chunks, one by one if the tenant refuses "or"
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
        state.writersOneByOne = true;
      }
      if (!state.writersOneByOne) return void (await mapLimit(chunks.slice(1), PARALLEL_CALLS, (chunk) => query(chunk).catch(() => {})));
    }
    await mapLimit(missing(), PARALLEL_CALLS, (id) => query([id]).catch(() => {}));
  }

  const unescapeProperty = (text) => text.replace(/\\u([0-9a-fA-F]{4})|\\(.)/g, (all, hex, char) => (hex ? String.fromCharCode(parseInt(hex, 16)) : ({ n: "\n", t: "\t", r: "\r", f: "\f" }[char] ?? char)));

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

  // .iflw: a JMS sender adapter reads the queue (consumer), a JMS receiver adapter writes to it (producer). {{x}} = externalized parameter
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

  // design-time bundle of a flow. the content api path differs between tenants, the first one that returns a zip is kept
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

  async function fetchDeployment(flowId) {
    const response = await makeCallPromiseV2("GET", `/api/v1/IntegrationRuntimeArtifacts('${odataKey(flowId)}')?$format=json`, false, "application/json", null, false, null, false);
    if (response?.successful) {
      const artifact = JSON.parse(response.responseText).d;
      return artifact ? { status: artifact.Status || "", version: artifact.Version || "" } : undefined;
    }
    return response?.status === 404 ? null : undefined;
  }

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
      return (await firstBase(async (base) => odataRows(await apiCall("GET", "JmsBrokers('Broker1')?$format=json", { base })).rows))[0] || null;
    } catch (error) {
      return null;
    }
  }

  // an exclusive queue is an EOIO sequence: the oldest message is the head, everything else waits behind it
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
    result.holding = Math.max(messages.length, queue.entries) - 1;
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

  async function fetchOverview(alsoLoad, onQueues, onDetail) {
    const queues = await fetchQueues();
    if (onQueues) onQueues(queues);
    const details = {};
    const wanted = queues.filter((queue) => (queue.exclusive === true && queue.entries > 0) || alsoLoad.includes(queue.name));
    await mapLimit(wanted, PARALLEL_CALLS, async (queue) => {
      details[queue.name] = await fetchDetail(queue);
      if (onDetail) onDetail(queue, details[queue.name]);
    });
    trackHeads(queues, details);
    return { queues, details };
  }

  const flowKey = (name) =>
    String(name)
      .toLowerCase()
      .replace(/[^a-z0-9]/g, "");
  const sameArtifact = (a, b) => flowKey(a) === flowKey(b);

  // producers: flows of the message logs or with a JMS receiver adapter on the queue. consumers: JMS sender adapter or failing log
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

  function queueConcurrency(queue, topology) {
    if (queue.exclusive === true) return 1;
    const settings = topology.consumers.map((item) => item.consumes);
    if (!settings.length || settings.some((adapter) => !adapter || !/^\d+$/.test(adapter.concurrency ?? ""))) return null;
    return settings.reduce((sum, adapter) => sum + Number(adapter.concurrency), 0);
  }

  // a message that became the head while the page was open has waited for its turn, not for the consumer
  function trackHeads(queues, details) {
    const now = Date.now();
    for (const queue of queues) {
      const detail = details[queue.name];
      if (queue.exclusive !== true || !detail?.messages) continue;
      const head = detail.messages[0];
      if (!head) {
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
        detail.mpl = await fetchMplInfo(detail.messages[0]).catch(() => null);
        await verifyConsumer(queue, detail);
      }
    } catch (error) {
      detail.error = error;
    }
    return detail;
  }

  // one flow run can write the same correlation id into several queues: a RETRY log only blocks the queue its flow uses (Where-Used)
  async function verifyConsumer(queue, detail) {
    const retry = detail.mpl?.retry;
    if (!retry?.IntegrationFlowName) return;
    detail.usedBy = await fetchUsedBy(queue.name).catch(() => null);
    if (!detail.usedBy?.length) return;
    const reads = detail.usedBy.some((artifact) => sameArtifact(artifact.name, retry.IntegrationFlowName) || sameArtifact(artifact.id, retry.IntegrationFlowName));
    if (!reads) detail.mpl = { ...detail.mpl, retry: null, failed: null, unrelated: retry };
  }

  function monitorLink(messageGuid) {
    const filter = typeof cpihMonitorFilter === "function" ? cpihMonitorFilter(cpiData.runtimeLocationId, { identifier: messageGuid }) : encodeURIComponent(JSON.stringify({ identifier: messageGuid }));
    return "/" + (cpiData.urlExtension || "") + "shell/monitoring/Messages/" + filter;
  }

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
        await apiCall("DELETE", messagePath(message), { csrf: true, base: queueBase() });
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

  async function openPayload(message) {
    state.payload = { message, files: null, bytes: null, error: null, logs: null };
    render();
    const payload = state.payload;
    fetchMplInfo(message)
      .then((info) => (payload.logs = info?.logs || []))
      .catch(() => (payload.logs = []))
      .then(() => state.payload === payload && payload.files && render());
    try {
      const response = await fetch(absolutePath(queueBase() + messagePath(message) + "/$value"), { credentials: "include" });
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

  const monitorOpen = () => !!state.root && state.root.isConnected && !!state.root.closest(".visible");

  async function refresh() {
    const run = ++state.run;
    state.loading = true;
    render();
    try {
      const showQueues = (queues) => {
        if (run !== state.run) return;
        state.queues = queues;
        state.loadError = null;
        for (const name of Object.keys(state.details)) if (!queues.some((queue) => queue.name === name)) delete state.details[name];
        render();
      };
      const showDetail = (queue, detail) => {
        if (run !== state.run) return;
        state.details[queue.name] = detail;
        render();
      };
      const [overview, broker] = await Promise.all([fetchOverview(state.selected ? [state.selected] : [], showQueues, showDetail), fetchBroker()]);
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

  // error text, Where-Used, producers and adapter settings: only for the queue that is open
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

  function sortedQueues() {
    const now = Date.now();
    return state.queues
      .map((queue) => ({ queue, analysis: analyze(queue, state.details[queue.name], state.stuckMinutes, now) }))
      .sort((a, b) => STATE_ORDER.indexOf(a.analysis.state) - STATE_ORDER.indexOf(b.analysis.state) || b.queue.entries - a.queue.entries || a.queue.name.localeCompare(b.queue.name));
  }

  function render() {
    const root = state.root;
    if (!root) return;
    const scrolls = [...root.querySelectorAll(".scrolling")].map((node) => node.scrollTop);
    const rows = sortedQueues();
    root.querySelector("[data-part=status]").textContent = state.loading ? "Loading…" : state.loadedAt ? "Updated " + new Date(state.loadedAt).toLocaleTimeString() : "";
    root.querySelector("[data-part=tiles]").replaceChildren(...renderTiles(rows));
    root.querySelector("[data-part=queues]").replaceChildren(renderQueues(rows));
    root.querySelector("[data-part=detail]").replaceChildren(...renderDetail(rows));
    root.querySelectorAll(".scrolling").forEach((node, index) => (node.scrollTop = scrolls[index] || 0));
  }

  function renderTiles(rows) {
    const now = Date.now();
    const eoio = rows.filter((row) => row.queue.exclusive === true);
    const blocked = eoio.filter((row) => row.analysis.state === "blocked");
    const stalled = eoio.filter((row) => ["stuck", "stopped"].includes(row.analysis.state));
    const holding = blocked.concat(stalled).reduce((sum, row) => sum + row.analysis.holding, 0);
    const oldest = blocked.reduce((min, row) => Math.min(min, row.analysis.since || Infinity), Infinity);
    const tile = (text, value, kind, title) => box(kind, [el("div", { class: "header", text: String(value) }), text], { title });
    const tiles = [
      tile("Queues", rows.length),
      tile("EOIO queues (exclusive)", eoio.length),
      tile("Blocked sequences", blocked.length, blocked.length ? "blocked" : "", "Exclusive queues whose first message fails and is retried"),
      tile("Without progress", stalled.length, stalled.length ? "stuck" : "", "Exclusive queues that are stopped or whose first message waits longer than the configured time"),
      tile("Messages on hold", holding, holding ? "stuck" : "", "Messages waiting behind the first message of a blocked or stalled sequence"),
      tile("Longest block", Number.isFinite(oldest) ? formatDuration(now - oldest) : "–", Number.isFinite(oldest) ? "blocked" : ""),
    ];
    const broker = state.broker;
    if (broker && toCount(broker.MaxCapacity) > 0) {
      const percent = Math.round((toCount(broker.Capacity) / toCount(broker.MaxCapacity)) * 100);
      tiles.push(tile("Broker capacity used", percent + " %", percent >= 95 ? "blocked" : percent >= 80 ? "stuck" : "", `${broker.QueueNumber ?? "?"} of ${broker.MaxQueueNumber ?? "?"} queues`));
    }
    return tiles;
  }

  function renderQueues(rows) {
    if (state.loadError) {
      const { status, attempts = [] } = state.loadError;
      const hint = status === 403 || status === 401 ? "Your user needs a monitoring role for message queues." : "The tenant may have no JMS message broker (Enterprise Messaging), or the queue API is not available here.";
      const tried = attempts.map((attempt) => el("p", { class: cls("mono"), text: `GET ${attempt.url} → ${attempt.status ? "HTTP " + attempt.status : attempt.text || "no answer"}` }));
      return box("loaderror", [el("p", { text: `The queues could not be loaded (HTTP ${status || "error"}).` }), el("p", { text: hint }), ...tried], { "data-part": "loaderror" });
    }
    const filter = state.queueFilter.trim().toLowerCase();
    const visible = rows.filter((row) => {
      if (filter && !row.queue.name.toLowerCase().includes(filter)) return false;
      if (state.onlyEoio && row.queue.exclusive !== true) return false;
      return !state.onlyProblems || ["blocked", "stuck", "stopped", "errors"].includes(row.analysis.state);
    });
    if (!visible.length) return box("", state.loading && !rows.length ? "Loading queues…" : rows.length ? "No queue matches the filter." : "No queues on this tenant.");
    const now = Date.now();
    const body = visible.map(({ queue, analysis }) => {
      const open = queue.name === state.selected ? "info" : "";
      const since = analysis.state === "blocked" && analysis.since ? " for " + formatDuration(now - analysis.since) : "";
      return el("tr", { tabindex: "0", onclick: () => selectQueue(queue.name), onkeydown: (event) => event.key === "Enter" && selectQueue(queue.name) }, [
        el("td", { class: `${open} ${cls("wrap")}` }, [queue.name + " ", queue.exclusive === true ? label("EOIO", "blue") : null, queue.active === false ? label("Stopped") : null]),
        el("td", { class: open, text: String(queue.entries) }),
        el("td", { class: TONE[analysis.state] || open, text: STATE_LABEL[analysis.state] + since }),
      ]);
    });
    return table(["Queue", "Entries", "Sequence"], body, "selectable " + cls("queues"));
  }

  function renderDetail(rows) {
    if (state.payload) return renderPayload();
    const row = rows.find((entry) => entry.queue.name === state.selected);
    if (!row) return [state.loadError ? "" : box("", "Select a queue to see its messages in order.")];
    const { queue, analysis } = row;
    const detail = state.details[queue.name];
    const extras = state.extras[queue.name] || {};
    const topology = buildTopology(queue, detail, extras);
    const header = el("div", { class: cls("bar") }, [
      el("strong", { class: "cpiHelper_copyable", text: queue.name }),
      queue.exclusive === true ? label("Exclusive (EOIO)", "blue") : queue.exclusive === false ? label("Non-exclusive") : null,
      queue.active === false ? label("Stopped") : null,
      el("span", { class: cls("muted"), text: queue.entries === 1 ? "1 entry" : queue.entries + " entries" }),
      el("span", { class: cls("grow") }),
      link("Standard queue monitor", "/" + (cpiData.urlExtension || "") + "shell/monitoring/MessageQueues"),
    ]);
    if (!detail) return [header, box("", "Loading messages…")];
    if (detail.error) {
      const reason = detail.error.timeout ? `the tenant gave no answer within ${MESSAGES_TIMEOUT / 1000} s` : `HTTP ${detail.error.status || "error"}`;
      return [header, box("loaderror", `The messages of this queue could not be loaded (${reason}).`, { "data-part": "detailerror" })];
    }
    return [header, renderBanner(queue, analysis, detail, extras, topology), renderTopology(queue, extras, topology), renderMessages(queue, analysis, detail)];
  }

  function renderFlowCard(item, role, queue, topology, extras) {
    const flow = item.flow;
    const deployment = flow?.deployment;
    const lines = [];
    const line = (text, muted) => lines.push(el("div", { class: muted ? cls("muted") : "", text }));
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
    const status = deployment === null ? label("Not deployed", "red") : deployment?.status === "STARTED" ? label("Started") : deployment?.status ? label(deployment.status, "red") : null;
    return el("div", { class: "ui segment", "data-card": role }, [el("b", {}, [link(item.name, flowLink(item.id), "Messages of this integration flow in the message monitor"), " ", status]), ...lines]);
  }

  function renderTopology(queue, extras, topology) {
    const loading = !extras.loaded || !extras.flowsLoaded;
    const lane = (title, role, cards, emptyText) =>
      el("div", { "data-lane": role }, [el("b", { class: cls("muted"), text: title }), ...(cards.length ? cards : [el("div", { class: "ui basic segment " + cls("muted"), text: loading ? "Looking…" : emptyText })])]);
    const flowCards = (role, items) => items.map((item) => renderFlowCard(item, role, queue, topology, extras));
    const concurrency = queueConcurrency(queue, topology);
    const reads =
      queue.exclusive === true
        ? ["1 consumer", "Exclusive: one message after the other, in order"]
        : concurrency === null
          ? ["–", loading ? "Reading adapter settings…" : "Number of concurrent processes not found"]
          : [concurrency === 1 ? "1 concurrent process" : concurrency + " concurrent processes", "per worker node, read in parallel without order"];
    const queueCard = el("div", { class: "ui blue message", "data-card": "queue" }, [
      el("div", { class: "header", text: reads[0] }),
      el("div", { text: reads[1] }),
      el("div", { class: cls("muted"), text: queue.entries === 1 ? "1 entry" : queue.entries + " entries" }),
    ]);
    const notes = [];
    const unreadable = loading ? [] : topology.others.filter((item) => item.flow?.error);
    const unmatched = loading ? [] : topology.others.filter((item) => !item.flow?.error);
    if (unreadable.length)
      notes.push(`Uses this queue, but its adapter settings are not readable: ${unreadable.map((item) => item.name + (item.flow.error.status ? ` (HTTP ${item.flow.error.status})` : "")).join(", ")}. It can be a producer or the consumer.`);
    if (unmatched.length) notes.push(`Also uses this queue, role not found: ${unmatched.map((item) => item.name).join(", ")}. Adapters like XI, AS2 or AS4 keep their messages in queues of their own, and a queue name can be set at runtime.`);
    if (topology.entries.length > FLOW_LIMIT) notes.push(`Adapter settings were read for the first ${FLOW_LIMIT} integration flows only.`);
    notes.push("Producers: message processing logs of the stored messages. Consumers and adapter settings: JMS adapters in the design-time version of the integration flows.");
    const noProducer = topology.total
      ? "No producer found: no message processing log for the stored messages and no JMS receiver adapter with this queue name."
      : "No producer found. The queue is empty and no flow that uses it has a JMS receiver adapter with this queue name.";
    return el("div", { "data-part": "topology" }, [
      el("div", { class: cls("topology") }, [
        lane("Producers", "producer", flowCards("producer", topology.producers), noProducer),
        "→",
        lane("Queue", "queue", [queueCard]),
        "→",
        lane("Consumers", "consumer", flowCards("consumer", topology.consumers), "No consumer found: no flow that uses this queue has a JMS sender adapter with this queue name."),
      ]),
      ...notes.map(note),
    ]);
  }

  function renderBanner(queue, analysis, detail, extras, topology) {
    const now = Date.now();
    const head = analysis.head;
    const total = plural(Math.max(detail.messages.length, queue.entries), "message");
    const lines = [];
    const actions = [];
    const say = (bold, text, muted) => lines.push(el("p", { class: muted ? cls("muted") : "" }, [bold ? el("b", { text: bold + " " }) : null, text]));
    const monitor = (logId) => logId && actions.push(el("a", { class: "ui mini button", href: monitorLink(logId), target: "_blank", rel: "noopener", text: "Open in message monitor" }));
    if (analysis.state === "empty") {
      say("", "The queue is empty.");
    } else if (queue.exclusive !== true) {
      const concurrency = queueConcurrency(queue, topology);
      const parallel = concurrency === null ? "A non-exclusive queue can be read by several processes in parallel" : `This queue is read by ${concurrency === 1 ? "1 process" : concurrency + " concurrent processes"} per worker node`;
      say("", `${plural(detail.messages.length, "message")}, ${analysis.failed} failed, ${analysis.overdue} overdue. ${parallel}, the order of the messages is not kept.`);
    } else if (analysis.state === "blocked") {
      const blocker = analysis.blocker;
      say("Sequence blocked.", `The first message fails and is retried${analysis.since ? " for " + formatDuration(now - analysis.since) : ""}. ${plural(analysis.holding, "message")} on hold behind it.`);
      const facts = [
        blocker?.IntegrationFlowName && "Integration flow: " + blocker.IntegrationFlowName,
        blocker?.Status && "Log status: " + blocker.Status,
        head.retryCount && "Retries: " + head.retryCount,
        head.nextRetry && "Next retry: " + formatTime(head.nextRetry),
      ].filter(Boolean);
      if (facts.length) say("", facts.join(" · "), true);
      const errorText = extras.errorOf === blocker?.MessageGuid ? extras.errorText : null;
      if (errorText) lines.push(el("pre", { class: cls("pre"), text: errorText.length > 4000 ? errorText.substring(0, 4000) + "…" : errorText }));
      else if (blocker && extras.loaded && extras.errorOf === blocker.MessageGuid) say("", "No error text in the message processing log.", true);
      monitor(blocker?.MessageGuid || head.mplId);
      actions.push(button("View payload", () => openPayload(head)));
      actions.push(button("Cancel blocking message…", () => deleteMessages(queue, [head], analysis), { class: "negative", title: "Deletes the first message from the queue so that the messages behind it continue" }));
    } else if (analysis.state === "stopped") {
      say("Queue stopped.", `No message is consumed until the queue is started again in the standard queue monitor. ${total} waiting.`);
    } else if (analysis.state === "stuck") {
      say(
        "No progress.",
        `The first message waits for ${formatDuration(now - analysis.since)} and no failing message processing log was found. Check that the integration flow that reads this queue is deployed and started. ${plural(analysis.holding, "message")} behind it.`
      );
      const down = topology.consumers.filter((item) => item.flow && (item.flow.deployment === null || (item.flow.deployment && item.flow.deployment.status !== "STARTED")));
      if (down.length) say("Consumer not running:", down.map((item) => `${item.name} (${item.flow.deployment === null ? "not deployed" : item.flow.deployment.status})`).join(", ") + ".");
      else if (extras.loaded && extras.flowsLoaded && !topology.consumers.length) say("", "No integration flow with a JMS sender adapter for this queue was found.");
      monitor(head.mplId);
      actions.push(button("View payload", () => openPayload(head)));
    } else {
      say("", `The sequence is processed in order. ${total} in the queue.`);
    }
    if (queue.exclusive === true && detail.mpl?.unrelated && analysis.state !== "blocked")
      say("", `A log with the same correlation ID is in status RETRY in ${detail.mpl.unrelated.IntegrationFlowName}. That flow does not use this queue, so it is not counted as blocking it.`, true);
    if (detail.truncated) say("", `Only ${detail.messages.length} of ${queue.entries} messages are loaded. If the tenant does not return them in queue order, the first message shown is not the first of the queue.`, true);
    const kind = queue.exclusive === true || analysis.state === "errors" ? analysis.state : "";
    return box(kind, [...lines, actions.length ? el("div", { class: cls("bar") }, actions) : null], { "data-part": "banner" });
  }

  function renderMessages(queue, analysis, detail) {
    if (!detail.messages.length) return box("", "No messages in this queue.");
    const now = Date.now();
    const filter = state.messageFilter.trim().toLowerCase();
    const writer = (message) => state.writers[message.mplId]?.flow || "";
    const numbered = detail.messages.map((message, position) => ({ message, position }));
    const matching = filter
      ? numbered.filter(({ message }) =>
          [message.jmsId, message.mplId, writer(message), message.sender, message.receiver, message.applicationId, message.messageType, message.correlationId, message.customStatus].some((value) => String(value).toLowerCase().includes(filter))
        )
      : numbered;
    const shown = matching.slice(0, MAX_ROWS);
    const selected = detail.messages.filter((message) => state.checked[message.jmsId]);
    const exclusive = queue.exclusive === true;
    const search = el("input", {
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
    });
    const toolbar = el("div", { class: cls("bar") }, [
      el("div", { class: "ui small input" }, search),
      el("span", { class: cls("muted"), text: matching.length === detail.messages.length ? plural(detail.messages.length, "message") : `${matching.length} of ${detail.messages.length} messages` }),
      el("span", { class: cls("grow") }),
      button(`Delete selected (${selected.length})…`, () => deleteMessages(queue, selected, analysis), { class: "negative", disabled: !selected.length }),
    ]);
    const headers = ["", exclusive ? "Pos." : "#", "Status", "Message ID", "Produced by", "JMS message ID", "In queue since", "Waiting", "Retries", "Next retry", "Due at", "Sender", "Receiver", "Application ID", "Type", "Correlation ID", ""];
    const cell = (text, extra) => el("td", { class: extra, text });
    const body = shown.map(({ message, position }) => {
      const status = messageStatus(message, position, queue, analysis, now);
      const overdue = message.overdueAt && message.overdueAt < now && status !== "overdue";
      const check = el("input", {
        type: "checkbox",
        "aria-label": "Select message",
        checked: !!state.checked[message.jmsId],
        onchange: (event) => (event.target.checked ? (state.checked[message.jmsId] = true) : delete state.checked[message.jmsId], render()),
      });
      return el("tr", {}, [
        el("td", {}, check),
        cell(String(position + 1)),
        cell(MESSAGE_LABEL[status] + (overdue ? " · overdue" : ""), TONE[status]),
        el("td", { class: cls("mono") }, message.mplId ? link(message.mplId, monitorLink(message.mplId), "Open the message processing log") : ""),
        cell(writer(message)),
        el("td", { class: cls("mono"), title: message.jmsId }, el("span", { class: "cpiHelper_copyable " + cls("clip"), text: message.jmsId })),
        cell(formatTime(message.createdAt)),
        cell(message.createdAt ? formatDuration(now - message.createdAt) : ""),
        cell(message.retryCount ? String(message.retryCount) : ""),
        cell(formatTime(message.nextRetry)),
        cell(formatTime(message.overdueAt)),
        cell(message.sender),
        cell(message.receiver),
        cell(message.applicationId),
        cell(message.messageType),
        cell(message.correlationId, cls("mono")),
        el(
          "td",
          {},
          button("Payload", () => openPayload(message), { class: "basic", title: "Show producer, consumer and the stored message" })
        ),
      ]);
    });
    return el("div", {}, [toolbar, table(headers, body), matching.length > shown.length ? note(`Showing the first ${shown.length} messages. Use the filter to narrow the list.`) : null]);
  }

  function renderPayload() {
    const payload = state.payload;
    const message = payload.message;
    const header = el("div", { class: cls("bar") }, [
      button("← Back to queue", () => ((state.payload = null), render())),
      el("strong", { text: "Stored message" }),
      el("span", { class: cls("mono") + " " + cls("muted"), text: message.mplId || shortId(message.jmsId) }),
      el("span", { class: cls("grow") }),
      button("Download zip", downloadPayload, { disabled: !payload.bytes }),
    ]);
    if (payload.error) return [header, box("loaderror", `The message could not be downloaded (HTTP ${payload.error.status || "error"}).`)];
    if (!payload.files) return [header, box("", "Loading message…")];
    const files = payload.files.map((file, index) => {
      let content;
      if (looksBinary(file.text)) content = note("Binary content, use Download zip.");
      else if (typeof formatTrace === "function" && file.text && !/\.prop(erties)?$/i.test(file.name)) content = formatTrace(file.text, `${PREFIX}_payload_${index}`, null, file.name.replace(/[^\w.-]+/g, "_"));
      else content = el("pre", { class: cls("pre"), text: file.text });
      return el("div", { "data-part": "file" }, [el("h5", { class: "ui header", text: file.name }), content]);
    });
    return [header, renderPath(payload), ...(files.length ? files : [box("", "The stored message has no content.")])];
  }

  function renderPath(payload) {
    const message = payload.message;
    const title = el("h5", { class: "ui header", text: "Message path" });
    const empty = !payload.logs ? "Loading message processing logs…" : payload.logs.length ? "" : "No message processing log found for this message. Logs are deleted after their retention time.";
    if (empty) return el("div", { "data-part": "path" }, [title, note(empty)]);
    const queue = state.queues.find((entry) => entry.name === message.queue);
    const consumers = queue ? buildTopology(queue, state.details[queue.name], state.extras[queue.name]).consumers : [];
    const written = toTime(payload.logs.find((log) => log.MessageGuid === message.mplId)?.LogStart) || message.createdAt || 0;
    const role = (log) => {
      if (log.MessageGuid === message.mplId) return label("Producer", "blue");
      if (consumers.some((item) => sameArtifact(item.id, log.IntegrationFlowName) || sameArtifact(item.name, log.IntegrationFlowName))) return label("Consumer", "blue");
      return label((toTime(log.LogStart) || 0) >= written ? "After the queue" : "Before the queue");
    };
    const rows = [...payload.logs]
      .sort((a, b) => (toTime(a.LogStart) || 0) - (toTime(b.LogStart) || 0))
      .map((log) =>
        el("tr", {}, [
          el("td", {}, role(log)),
          el("td", { text: log.IntegrationFlowName || "" }),
          el("td", { class: TONE[log.Status], text: log.Status || "?" }),
          el("td", { text: formatTime(toTime(log.LogStart)) }),
          el("td", { text: formatTime(toTime(log.LogEnd)) }),
          el("td", { class: cls("mono") }, link(log.MessageGuid, monitorLink(log.MessageGuid), "Open the message processing log")),
        ])
      );
    return el("div", { "data-part": "path" }, [
      title,
      table(["Role", "Integration flow", "Log status", "Start", "End", "Message ID"], rows),
      note("Message processing logs with the correlation ID of this message. A consumer log appears once the consuming flow has picked the message up."),
    ]);
  }

  function ensureStyles() {
    if (!document.getElementById(PREFIX + "_styles")) document.head.appendChild(el("style", { id: PREFIX + "_styles", text: CSS }));
  }

  function buildRoot() {
    const checkbox = (text, key) => el("label", {}, [el("input", { type: "checkbox", checked: state[key], onchange: (event) => ((state[key] = event.target.checked), render()) }), " " + text]);
    const intervals = [
      [0, "Auto refresh off"],
      [30, "Every 30 s"],
      [60, "Every minute"],
      [300, "Every 5 minutes"],
    ];
    return el("div", { class: PREFIX }, [
      el("div", { class: cls("bar") }, [
        el("div", { class: "ui small input" }, el("input", { type: "search", placeholder: "Filter queues", oninput: (event) => ((state.queueFilter = event.target.value), render()) })),
        checkbox("EOIO queues only", "onlyEoio"),
        checkbox("Problems only", "onlyProblems"),
        el("span", { class: cls("grow") }),
        el("span", { class: cls("muted"), "data-part": "status" }),
        el(
          "select",
          { "aria-label": "Auto refresh", onchange: (event) => setAutoRefresh(Number(event.target.value)) },
          intervals.map(([value, text]) => el("option", { value: String(value), text }))
        ),
        button("Refresh", () => refresh(), { class: "primary" }),
      ]),
      el("div", { class: cls("tiles"), "data-part": "tiles" }),
      el("div", { class: cls("layout") }, [el("div", { class: "ui segment", "data-part": "queues" }), el("div", { class: "ui segment", "data-part": "detail" })]),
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

  // optional toast for newly blocked EOIO queues while the monitor is closed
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
