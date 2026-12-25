"use strict";

const scenarios = [
  ["scenario_A_baseline", "Baseline", "Sequential dispatch", "Baseline"],
  ["scenario_B_hard_kill_worker_1", "Worker Crash", "Kill & recover", "Crash"],
  ["scenario_C_egress_delay_150ms", "Delayed ACK", "150 ms ACK delay", "Delay"],
  ["scenario_D_loss_10pct", "Packet Loss", "10% packet loss", "Loss"],
];
const $ = id => document.getElementById(id);
const number = value => value == null ? "—" : value.toLocaleString("en-US");
let selected = 0, seed = 361, cases = [], filter = -1, current, token, timer, busy = false;
let displayedArtifacts = "";
const scenarioIndex = id => scenarios.findIndex(item => item[0] === id);

function element(tag, text, className) {
  const el = document.createElement(tag);
  if (text != null) el.textContent = text;
  if (className) el.className = className;
  return el;
}

function choice(label, active, onClick, className) {
  const button = element("button", label, className);
  button.setAttribute("aria-pressed", active);
  button.addEventListener("click", onClick);
  return button;
}

function screen(name) {
  for (const key of ["live", "saved"]) {
    $(key).hidden = key !== name;
    $(key + "-tab").setAttribute("aria-pressed", key === name);
  }
}

function updateButtons(value) {
  busy = value;
  $("run").disabled = busy || !token;
  $("rerun").disabled = busy || !current || !token;
}

function selectScenario(index, runSeed = 361) {
  selected = index;
  seed = runSeed;
  $("scenarios").replaceChildren(...scenarios.map(([, title, description], i) => {
    const btn = choice(null, i === index, () => selectScenario(i), "scenario");
    btn.append(element("strong", title), element("small", description));
    return btn;
  }));
  $("scenario-title").textContent = scenarios[index][1];
  $("scenario-details").textContent =
    `4 workers · 1,000 tasks · Seed ${seed} · ${index > 1 ? "Software simulation" : "Local UDP run"}`;
}

function metric(label, value, style) {
  const card = element("div", null, "metric");
  card.append(element("small", label), element("strong", value, style));
  return card;
}

function artifactLinks(target, source, run) {
  const fileLink = (filename, label) => {
    const link = element("a", label || filename);
    link.href = `/files/${source}/${run.id}/${encodeURIComponent(filename)}`;
    if (filename.endsWith(".pcap")) link.download = filename;
    else {
      link.target = "_blank";
      link.rel = "noopener";
    }
    return link;
  };
  const group = (title, files) => {
    const details = element("details");
    const list = element("div", null, "file-list");
    details.append(element("summary", title), list);
    list.append(...files.map(name => fileLink(name)));
    return details;
  };
  const links = element("div", null, "links");
  for (const [title, suffix] of [["View logs", ".log"], ["Open CSV", ".csv"], ["Run metadata", ".json"]]) {
    const files = run.files.filter(name => name.endsWith(suffix));
    if (files.length) links.append(group(title, files));
  }
  for (const file of run.files.filter(name => name.endsWith(".pcap"))) links.append(fileLink(file, "Get PCAP"));
  $(target).replaceChildren(links);
}

function crashDescription(run) {
  const crash = run.crash;
  if (!crash || crash.killed_exit_code == null) return "";
  const recovery = crash.survivor_worker_id == null ? "" :
    ` Worker ${crash.survivor_worker_id} returned the result on attempt ${crash.final_attempt_num}.`;
  return `Worker ${crash.worker_id} exited during Task ${crash.interrupted_task_id}.${recovery}`;
}

function showSaved() {
  $("saved-count").textContent = `${cases.length} recorded Linux netem runs`;
  const groups = [-1, ...scenarios.map((_, index) => index)];
  $("filters").replaceChildren(...groups.map(index => {
    const count = cases.filter(run => index === -1 || scenarioIndex(run.scenario) === index).length;
    return choice(`${index === -1 ? "All" : scenarios[index][3]} ${count}`, index === filter, () => {
      filter = index;
      current = undefined;
      showSaved();
    });
  }));
  const visible = cases.filter(run => filter === -1 || scenarioIndex(run.scenario) === filter);
  current ||= visible[0];
  $("case-list").replaceChildren(...visible.map(run => {
    const title = `${scenarios[scenarioIndex(run.scenario)][1]} / Run ${run.number}`;
    const row = choice(null, run === current, () => { current = run; showSaved(); }, "case-row");
    const description = element("span");
    description.append(element("strong", title), element("small", `Seed ${run.seed}`));
    row.append(description, element("strong", run.result, run.result === "PASS" ? "pass" : "failure"));
    return row;
  }));
  if (!current) return;
  $("case-title").textContent = `${scenarios[scenarioIndex(current.scenario)][1]} / Run ${current.number}`;
  $("case-details").textContent = `Recorded Linux netem · Seed ${current.seed} · ${current.workers} workers · ${current.result}`;
  $("case-stats").replaceChildren(metric("Completed", `${number(current.completed)} / ${number(current.tasks)}`),
    metric("Duration", current.seconds == null ? "—" : `${current.seconds.toFixed(3)} s`),
    metric("Reassigned", number(current.reassigned)));
  $("case-crash").textContent = crashDescription(current);
  artifactLinks("saved-files", "saved", current);
  updateButtons(busy);
}

async function request(path, options) {
  const response = await fetch(path, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || "Request failed.");
  return data;
}

function showError(error) {
  $("error").textContent = error.message;
  $("error").hidden = false;
}

function displayRun(run) {
  if (!run) return;
  const running = run.result === "Running";
  const index = scenarioIndex(run.scenario);
  $("live-result").hidden = false;
  $("live-stats").replaceChildren(
    metric("Result", run.result, run.result === "PASS" ? "pass" : running ? "" : "failure"),
    metric("Tasks completed", `${number(run.completed)} / ${number(run.tasks)}`),
    metric(index === 1 ? "Recovered task" : "Reassigned",
      number(index === 1 ? (run.crash?.survivor_worker_id ? run.crash.interrupted_task_id : null) : run.reassigned)),
    metric("Duplicate results", number(run.duplicates)),
  );
  $("progress").max = run.tasks;
  $("progress").value = run.completed ?? 0;
  const stage = !running ? `Finished · ${run.result} · Exit ${run.exitCode}`
    : run.completed === run.tasks ? "Checking acknowledgments and saving results…"
      : `Running · ${run.registered} / 4 workers registered · ${number(run.completed)} tasks accepted`;
  $("progress-description").textContent =
    `${scenarios[index][1]} · Seed ${run.seed} · ${index > 1 ? "Software simulation · " : ""}${stage}`;
  $("live-crash").textContent = crashDescription(run) || run.events.join(" · ");
  $("failed-checks").textContent = run.failedChecks?.length ? "Failed checks: " + run.failedChecks.join(", ") : "";
  $("console").textContent = run.tail;
  $("console").hidden = !run.tail;
  $("output-path").textContent = `Live output · ${run.path}`;
  const keys = JSON.stringify([run.id, run.files]);
  if (keys !== displayedArtifacts) {
    artifactLinks("live-files", "live", run);
    displayedArtifacts = keys;
  }
  updateButtons(running);
  if (running) timer = setTimeout(poll, 700);
}

async function poll() {
  try {
    displayRun(await request("/api/live"));
  } catch (error) {
    showError(error);
    if (busy) timer = setTimeout(poll, 1800);
  }
}

async function start(index, runSeed) {
  if (busy) return;
  clearTimeout(timer);
  screen("live");
  selectScenario(index, runSeed);
  $("live-result").hidden = true;
  $("error").hidden = true;
  updateButtons(true);
  try {
    displayRun(await request("/api/live", {
      method: "POST",
      headers: {"Content-Type": "application/json", "X-Demo-Token": token},
      body: JSON.stringify({scenario: scenarios[index][0], seed: runSeed}),
    }));
  } catch (error) {
    showError(error);
    updateButtons(false);
    await poll();
  }
}

$("live-tab").addEventListener("click", () => screen("live"));
$("saved-tab").addEventListener("click", () => screen("saved"));
$("run").addEventListener("click", () => start(selected, seed));
$("rerun").addEventListener("click", () => start(scenarioIndex(current.scenario), current.seed));
selectScenario(0);
request("/api/cases").then(data => {
  cases = data.cases;
  token = data.token;
  showSaved();
  return poll();
}).catch(showError);
