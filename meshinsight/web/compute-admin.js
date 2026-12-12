// Salle de contrôle: polls /admin/state (queues, workers, jobs, audit) and /admin/site (site services).
const $ = selector => document.querySelector(selector);
const REFRESH_MS = 5000;
// A worker that has not called in for this long is reported as silent.
const SILENT_S = 180;

const jobStates = {
  queued: ["En attente", "off"], running: ["En cours", "busy"], submitted: ["À vérifier", "check"],
  validated: ["Validée", "ok"], local: ["Calculée par le site", "ok"], failed: ["Échouée", "down"],
  quarantined: ["En quarantaine", "warn"],
};
const pipelineOrder = ["queued", "running", "submitted", "validated", "local", "quarantined", "failed"];
// `any` jobs go to whichever worker claims first, CPU or GPU.
const resourceName = resource => resource === "any" ? "CPU ou GPU" : resource.toUpperCase();
const shortId = id => id.length > 20 ? id.slice(0, 12) + "…" : id;
const categories = {"coverage-tile-v1": "Tuile de couverture", "coverage-histogram-v1": "Histogramme de couverture"};
const auditLabels = {
  enroll: "Inscription d’un worker", invite: "Invitation créée", suspend: "Worker suspendu",
  resume: "Worker réactivé", revoke: "Worker révoqué", retry: "Tâche relancée",
  "cpu_paused:on": "File CPU mise en pause", "cpu_paused:off": "File CPU reprise",
  "gpu_paused:on": "File GPU mise en pause", "gpu_paused:off": "File GPU reprise",
  "community:on": "Inscriptions ouvertes", "community:off": "Inscriptions fermées",
};

let filter = null;          // job status selected in the pipeline, or null for all
let last = null;            // last /admin/state payload
let lastSite = null;
let fetchedAt = 0;

const number = value => new Intl.NumberFormat("fr-BE").format(value);
const plural = (count, one, many) => number(count) + " " + (count === 1 ? one : many);
const time = value => new Date(value * 1000).toLocaleTimeString("fr-BE", {hour: "2-digit", minute: "2-digit"});
const day = value => new Date(value * 1000).toLocaleDateString("fr-BE", {weekday: "long", day: "numeric", month: "long"});
const full = value => value == null ? "jamais" : new Date(value * 1000).toLocaleString("fr-BE");

function ago(value, now = Date.now() / 1000) {
  if (value == null) return "jamais";
  const s = Math.max(0, Math.round(now - value));
  if (s < 60) return "il y a " + s + " s";
  if (s < 3600) return "il y a " + Math.round(s / 60) + " min";
  if (s < 86400) return "il y a " + Math.round(s / 3600) + " h";
  return "le " + new Date(value * 1000).toLocaleDateString("fr-BE");
}

function duration(seconds) {
  if (seconds == null) return "—";
  if (seconds < 90) return Math.round(seconds) + " s";
  if (seconds < 5400) return Math.round(seconds / 60) + " min";
  return (Math.round(seconds / 360) / 10).toLocaleString("fr-BE") + " h";
}

function el(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attributes)) {
    if (value == null || value === false) continue;
    if (key === "class") node.className = value;
    else if (key === "text") node.textContent = value;
    else if (key.startsWith("data-") || key.startsWith("aria-") || ["role", "title", "type", "datetime"].includes(key))
      node.setAttribute(key, value);
    else node[key] = value;
  }
  node.append(...children.filter(child => child != null));
  return node;
}
const led = level => el("span", {class: "led", "data-level": level, "aria-hidden": "true"});

async function call(path, value) {
  const request = {cache: "no-store"};
  if (value) {
    request.method = "POST";
    request.body = JSON.stringify(value);
    request.headers = {"Content-Type": "application/json", "X-BeMesh-Admin": "1"};
  }
  const response = await fetch("/admin/" + path, request);
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(data.error || "Le serveur a répondu " + response.status);
  return data;
}

function alarm(message) {
  $("#alarm").hidden = !message;
  $("#alarm").textContent = message || "";
}

function toast(message) {
  const node = el("p", {class: "toast", role: "status", text: message});
  document.body.append(node);
  setTimeout(() => node.remove(), 2400);
}

// Runs a control action, then refreshes; the button stays disabled meanwhile.
function control(button, body, done) {
  button.addEventListener("click", async () => {
    if (body.confirm && !window.confirm(body.confirm)) return;
    button.disabled = true;
    try {
      const {confirm, ...payload} = body;
      await call("control", payload);
      if (done) toast(done);
      alarm(null);
      await refresh();
    } catch (error) {
      alarm("Action refusée : " + error.message);
    } finally {
      button.disabled = false;
    }
  });
  return button;
}

/* ---------- Site services ---------- */

function services(site, now) {
  const rows = [];
  const add = (name, level, detail) => rows.push({name, level, detail});
  const state = section => section.status === "disabled" ? ["off", "Désactivé sur ce serveur"]
    : section.status === "unavailable" ? ["down", "Ne répond pas"] : null;

  const {report, reception, wardrive, scans} = site;
  const reportState = state(report);
  if (reportState) add("Rapport publié", ...reportState);
  else {
    const age = now - (report.computed_at ?? 0);
    const facts = [report.version && "version " + report.version,
      report.score != null && "score " + report.score,
      report.compute_seconds != null && duration(report.compute_seconds) + " de calcul"].filter(Boolean);
    add("Rapport publié", age > 5400 ? "down" : age > 2700 ? "warn" : "ok",
      "Publié " + ago(report.computed_at, now) + (facts.length ? ", " + facts.join(", ") : ""));
  }

  const receptionState = state(reception);
  if (receptionState) add("Collecte mesh", ...receptionState);
  else {
    const age = now - (reception.latest ?? 0);
    add("Collecte mesh", age > 3600 ? "down" : age > 600 ? "warn" : "ok",
      reception.latest == null ? "Aucune réception enregistrée" : "Dernier paquet reçu " + ago(reception.latest, now));
  }

  if (reportState) add("Modèle radio", ...reportState);
  else {
    const model = report.model ?? {};
    const level = !model.ok ? "warn" : model.applied ? "ok" : "warn";
    // `device` is either where it ran or, since 2.4x, the training summary (links, repeaters…).
    const device = typeof model.device === "string" ? model.device
      : model.device?.links != null ? plural(model.device.links, "lien", "liens") + " d’entraînement"
        + (model.device.repeaters != null ? ", " + plural(model.device.repeaters, "répéteur", "répéteurs") : "") : null;
    const reason = typeof model.reason === "string" && model.reason !== "applied" ? model.reason : null;
    const facts = [model.ok ? (model.applied ? "Appliqué" : "Entraîné mais non appliqué") : "Indisponible",
      model.trained != null && "entraîné " + ago(model.trained, now), device, reason].filter(Boolean);
    add("Modèle radio", level, facts.join(", "));
  }

  const wardriveState = state(wardrive);
  if (wardriveState) add("Wardriving, 24 h", ...wardriveState);
  else {
    const channels = wardrive.channels ?? [];
    const total = channels.reduce((sum, row) => sum + row.count, 0);
    add("Wardriving, 24 h", total ? "ok" : "off", total
      ? plural(total, "relevé", "relevés") + " (" + channels.map(row => row.via + " " + number(row.count)).join(", ")
        + "), dernier " + ago(Math.max(...channels.map(row => row.latest)), now)
      : "Aucun relevé reçu");
  }

  const scanState = state(scans);
  if (scanState) add("Scans de rue", ...scanState);
  else {
    const counts = scans.counts ?? [];
    const failed = counts.find(row => row.state === "failed")?.count ?? 0;
    add("Scans de rue", failed ? "warn" : counts.length ? "ok" : "off",
      counts.length ? counts.map(row => number(row.count) + " " + scanStateLabel(row.state)).join(", ") : "Aucun scan");
  }
  return rows;
}

function scanStateLabel(state) {
  return {received: "reçus", queued: "en attente", processing: "en traitement", done: "terminés",
    rescan: "à refaire", failed: "en échec"}[state] ?? state;
}

function renderServices(rows) {
  $("#services").replaceChildren(...rows.map(row =>
    el("li", {"data-level": row.level}, led(row.level), el("b", {text: row.name}), el("small", {text: row.detail}))));
}

/* ---------- Queues ---------- */

function renderSwitches(flags) {
  const items = [
    ["cpu_paused", "File CPU", "Distribue les tâches CPU", "En pause", true],
    ["gpu_paused", "File GPU", "Distribue les tâches GPU", "En pause", true],
    ["community", "Inscriptions des bénévoles", "Les machines peuvent rejoindre", "Fermées, bénévoles arrêtés", false],
  ];
  $("#switches").replaceChildren(...items.filter(([name]) => name in flags).map(([name, label, on, off, inverted]) => {
    const running = inverted ? !flags[name] : Boolean(flags[name]);
    const button = el("button", {type: "button", class: "switch", role: "switch", "aria-checked": String(running)},
      el("span", {}, el("b", {text: label}), el("small", {text: running ? on : off})), el("span", {class: "toggle"}));
    const enabled = !flags[name];
    const confirm = name === "community" && flags[name]
      ? "Fermer les inscriptions arrête aussi les tâches en cours des workers bénévoles. Continuer ?" : null;
    const done = label + (running ? (inverted ? " mise en pause" : " fermées") : (inverted ? " reprise" : " ouvertes"));
    return el("li", {}, control(button, {action: "flag", target: name, enabled, confirm}, done));
  }));
}

/* ---------- Rack ---------- */

function capabilities(worker) {
  try { return worker.caps ? JSON.parse(worker.caps) : null; } catch { return null; }
}

function renderRack(data) {
  const now = data.now;
  const running = {};
  for (const job of data.jobs) if (job.status === "running" && job.worker) (running[job.worker] ??= []).push(job);
  const live = data.workers.filter(w => w.status !== "revoked");
  const retired = data.workers.filter(w => w.status === "revoked");

  const units = live.map(worker => {
    const caps = capabilities(worker);
    const jobs = running[worker.id] ?? [];
    const silent = worker.status === "active" && (worker.seen == null || now - worker.seen > SILENT_S);
    const level = worker.status === "suspended" ? "off" : silent ? "warn" : jobs.length ? "busy" : "ok";
    const condition = worker.status === "suspended" ? "Suspendu" : silent ? "Silencieux" : jobs.length ? "Calcule" : "Prêt";
    const name = worker.alias || worker.id;
    const slots = Math.max(caps?.slots ?? 1, jobs.length);
    const memory = caps?.memory_mb ? (Math.round(caps.memory_mb / 102.4) / 10).toLocaleString("fr-BE") + " Go" : null;

    const bay = el("div", {class: "slots", role: "img",
      "aria-label": jobs.length + " slot(s) occupé(s) sur " + slots});
    for (let i = 0; i < slots; i++) {
      const job = jobs[i];
      const slot = el("span", {class: job ? "slot on" : "slot", title: job ? shortId(job.id) : "Slot libre"});
      slot.style.setProperty("--i", i);
      bay.append(slot);
    }

    const actions = el("div", {class: "act"},
      worker.status === "active"
        ? control(el("button", {type: "button", class: "quiet", text: "Suspendre", "aria-label": "Suspendre " + name}),
          {action: "suspend", target: worker.id}, name + " suspendu")
        : control(el("button", {type: "button", class: "quiet", text: "Réactiver", "aria-label": "Réactiver " + name}),
          {action: "resume", target: worker.id}, name + " réactivé"),
      control(el("button", {type: "button", class: "danger", text: "Révoquer", "aria-label": "Révoquer " + name}),
        {action: "revoke", target: worker.id,
          confirm: "Révoquer définitivement " + name + " ? Son jeton ne pourra plus jamais servir."}, name + " révoqué"));

    return el("li", {class: "unit", "data-level": level, "data-state": worker.status}, led(level),
      el("div", {class: "id"},
        el("b", {text: name, title: worker.id}),
        el("small", {text: condition + ", vu " + ago(worker.seen, now)})),
      el("div", {class: "spec"},
        el("span", {text: [worker.resource.toUpperCase(), caps?.cores && caps.cores + " cœurs", memory]
          .filter(Boolean).join(", ")}),
        el("small", {text: [worker.trust === "trusted" ? "De confiance" : "Bénévole", caps?.engine, caps?.arch,
          caps?.version && "v" + caps.version].filter(Boolean).join(", ")})),
      bay,
      el("div", {class: "meter"},
        el("span", {text: plural(worker.verified ?? 0, "tuile vérifiée", "tuiles vérifiées")}),
        el("small", {class: worker.strikes ? "fault" : null,
          text: worker.strikes ? plural(worker.strikes, "faute", "fautes") : "Aucune faute"}),
        el("small", {class: worker.reliability === "suspect" ? "fault" : null,
          text: {nouveau: "Nouveau", fiable: "Fiable", suspect: "Suspect"}[worker.reliability]
            + (worker.maxdev > 0.005 ? ", écart " + worker.maxdev.toFixed(3) : "")})),
      actions);
  });

  if (!units.length) {
    units.push(el("li", {class: "blank", text: data.flags.community
      ? "Aucun worker en service. Lancez la commande d’installation sur une machine équipée de Docker."
      : "Aucun worker en service. Ouvrez les inscriptions, puis lancez la commande d’installation."}));
  }
  $("#rack").replaceChildren(...units);

  const busySlots = Object.values(running).reduce((sum, jobs) => sum + jobs.length, 0);
  const totalSlots = live.filter(w => w.status === "active")
    .reduce((sum, w) => sum + (capabilities(w)?.slots ?? 1), 0);
  const silent = live.filter(w => w.status === "active" && (w.seen == null || now - w.seen > SILENT_S)).length;
  $("#fleet").textContent = live.length
    ? plural(live.length, "machine", "machines") + ", " + number(busySlots) + " slots occupés sur " + number(totalSlots)
      + (silent ? ", " + plural(silent, "silencieuse", "silencieuses") : "")
    : "";

  const details = $("#retired");
  details.hidden = !retired.length;
  details.querySelector("summary").textContent = plural(retired.length, "worker révoqué", "workers révoqués");
  details.querySelector("ul").replaceChildren(...retired.map(w =>
    el("li", {text: (w.alias || w.id) + ", vu pour la dernière fois " + ago(w.seen, now)})));
  return {silent};
}

/* ---------- Pipeline and jobs ---------- */

function renderPipeline(counts) {
  const lanes = {};
  for (const row of counts) (lanes[row.resource] ??= {})[row.status] = row.count;
  const resources = Object.keys(lanes).sort();
  if (!resources.length) {
    $("#pipeline").replaceChildren(el("p", {class: "lane-empty",
      text: "La file est vide. Elle se remplit à la prochaine analyse nationale, toutes les 15 minutes."}));
    return;
  }
  $("#pipeline").replaceChildren(...resources.map(resource => {
    const bar = el("div", {class: "lane-bar"});
    for (const status of pipelineOrder) {
      const count = lanes[resource][status];
      if (!count) continue;
      const [label, level] = jobStates[status];
      const key = resource + ":" + status;
      const button = el("button", {type: "button", "aria-pressed": String(filter === key),
        title: number(count) + " " + label.toLowerCase() + ", cliquer pour filtrer"}, el("b", {text: number(count)}), label);
      button.style.setProperty("--c", `var(--${level})`);
      button.style.setProperty("--n", Math.max(count, 1));
      button.addEventListener("click", () => {
        filter = filter === key ? null : key;
        render();
      });
      bar.append(button);
    }
    return el("div", {class: "lane"}, el("b", {text: resourceName(resource)}), bar);
  }));
}

function renderJobs(data) {
  const jobs = filter
    ? data.jobs.filter(job => job.resource + ":" + job.status === filter)
    : data.jobs;
  const [resource, status] = filter ? filter.split(":") : [];
  $("#jobs-scope").textContent = filter
    ? "Filtre : " + resourceName(resource) + ", " + jobStates[status][0].toLowerCase()
    : data.jobs.length ? "Les " + number(data.jobs.length) + " plus récentes" : "";
  if (!jobs.length) {
    // An empty queue is already said by the pipeline.
    if (!data.counts.length) { $("#jobs").replaceChildren(); return; }
    $("#jobs").replaceChildren(el("p", {class: "empty", text: filter
      ? "Aucune tâche dans cet état parmi les plus récentes."
      : "Aucune tâche pour l’instant. La file se remplit à la prochaine analyse."}));
    return;
  }
  const workerNames = Object.fromEntries(data.workers.map(w => [w.id, w.alias || w.id]));
  const head = ["Unité", "Catégorie", "Ressource", "Worker", "État", ["Tentatives", "num"], ["Attente", "num"],
    ["Calcul", "num"], "Dernière erreur", ""];
  const table = el("table", {},
    el("thead", {}, el("tr", {}, ...head.map(h => {
      const [text, cls] = Array.isArray(h) ? h : [h];
      return el("th", {scope: "col", class: cls, text});
    }))),
    el("tbody", {}, ...jobs.map(job => {
      const [label, level] = jobStates[job.status] ?? [job.status, "off"];
      const started = job.started != null && job.status !== "queued";
      const retry = ["failed", "quarantined"].includes(job.status) && job.category !== "coverage-tile-v1";
      return el("tr", {},
        el("td", {class: "id", text: shortId(job.id), title: job.id}),
        el("td", {class: "nowrap", text: categories[job.category] ?? job.category}),
        el("td", {class: "nowrap", text: resourceName(job.resource)}),
        el("td", {class: "nowrap", text: job.worker ? workerNames[job.worker] ?? job.worker : "—"}),
        el("td", {}, el("span", {class: "state"}, led(level), label)),
        el("td", {class: "num", text: job.attempts}),
        el("td", {class: "num", text: started ? duration(Math.max(0, job.started - job.queued)) : "—"}),
        el("td", {class: "num", text: started ? duration((job.ended ?? data.now) - job.started) : "—"}),
        el("td", {class: "err", text: job.error ?? ""}),
        el("td", {}, retry ? control(el("button", {type: "button", class: "quiet", text: "Relancer"}),
          {action: "retry", target: job.id}, "Tâche relancée") : null));
    })));
  $("#jobs").replaceChildren(table);
}

/* ---------- Journal ---------- */

function renderAudit(entries) {
  const items = [];
  let current = null;
  for (const entry of entries.slice(0, 60)) {
    const label = day(entry.at);
    if (label !== current) {
      current = label;
      items.push(el("li", {}, el("span", {class: "day", text: label.charAt(0).toUpperCase() + label.slice(1)})));
    }
    items.push(el("li", {},
      el("time", {datetime: new Date(entry.at * 1000).toISOString(), title: full(entry.at), text: time(entry.at)}),
      el("span", {}, auditLabels[entry.action] ?? entry.action, el("span", {class: "target", text: entry.target}))));
  }
  $("#audit").replaceChildren(...(items.length ? items : [el("li", {class: "empty", text: "Aucune action enregistrée."})]));
}

/* ---------- Verdict ---------- */

function renderVerdict(serviceRows, fleet, data) {
  const issues = [];
  let level = "ok";
  for (const row of serviceRows) {
    if (row.level === "down") { level = "down"; issues.push(row.name.toLowerCase() + " en panne"); }
    else if (row.level === "warn") { if (level === "ok") level = "warn"; issues.push(row.name.toLowerCase() + " à vérifier"); }
  }
  if (fleet.silent) {
    if (level === "ok") level = "warn";
    issues.push(plural(fleet.silent, "worker silencieux", "workers silencieux"));
  }
  const broken = data.counts.filter(row => ["failed", "quarantined"].includes(row.status))
    .reduce((sum, row) => sum + row.count, 0);
  if (broken) {
    if (level === "ok") level = "warn";
    issues.push(plural(broken, "tâche en échec ou en quarantaine", "tâches en échec ou en quarantaine"));
  }
  $("#verdict").dataset.level = level;
  $("#verdict-title").textContent = level === "ok" ? "Tout fonctionne."
    : issues.length === 1 ? "Un point demande votre attention :" : issues.length + " points demandent votre attention :";
  $("#verdict-detail").textContent = issues.join(", ");
}

/* ---------- Loop ---------- */

function render() {
  if (!last) return;
  const now = last.now;
  const serviceRows = lastSite ? services(lastSite, now) : [];
  if (lastSite) renderServices(serviceRows);
  renderSwitches(last.flags);
  const fleet = renderRack(last);
  renderPipeline(last.counts);
  renderJobs(last);
  renderAudit(last.audit);
  renderVerdict(serviceRows, fleet, last);
}

async function refresh() {
  const [state, site] = await Promise.allSettled([call("state"), call("site")]);
  if (state.status === "fulfilled") { last = state.value; fetchedAt = Date.now(); }
  if (site.status === "fulfilled") lastSite = site.value;
  else if (!lastSite) $("#services").replaceChildren(el("li", {"data-level": "down"}, led("down"),
    el("b", {text: "Supervision indisponible"}), el("small", {text: site.reason.message})));
  const failure = [state, site].find(result => result.status === "rejected");
  alarm(failure ? "Actualisation impossible : " + failure.reason.message + ". Les données affichées peuvent être anciennes." : null);
  render();
}

function tick() {
  $("#clock").textContent = fetchedAt
    ? "Actualisé " + ago(fetchedAt / 1000) + ", toutes les " + REFRESH_MS / 1000 + " s" : "";
}

$("#copy").addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText($("#install").textContent);
    toast("Commande copiée");
  } catch {
    getSelection().selectAllChildren($("#install"));
    toast("Sélectionnée : copiez avec Ctrl+C");
  }
});

async function loop() {
  await refresh().catch(error => alarm(error.message));
  setTimeout(loop, REFRESH_MS);
}
loop();
setInterval(tick, 1000);
