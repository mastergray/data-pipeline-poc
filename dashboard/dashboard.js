const directory = document.querySelector("#services");
const links = document.querySelector("#links");
const all = document.querySelector("#all");

const single = document.querySelector("#single");
const picker = document.querySelector("#service");

function render(services, mode) {
  const focused = mode === "single";
  const expanded = mode !== "links";
  for (const button of [links, single, all]) {
    button.setAttribute("aria-pressed", String(button.id === mode));
  }
  document.querySelector("#service-picker").hidden = !focused;
  directory.classList.toggle("grid", expanded);
  document.querySelector("main").classList.toggle("single-view", focused);
  directory.replaceChildren();
  for (const [name, description, href, embed] of services) {
    if (focused && name !== picker.value) continue;
    if (focused) {
      const direct = document.querySelector("#open-service");
      direct.href = href;
      direct.hidden = !embed;
    }
    const card = document.createElement("article");
    const heading = document.createElement("h2");
    const anchor = document.createElement("a");
    anchor.href = href;
    anchor.target = "_blank";
    anchor.rel = "noopener";
    anchor.textContent = focused
      ? `Open ${name} in a new window`
      : expanded
        ? "Open in new tab"
        : name;
    if (expanded) heading.textContent = name;
    else heading.append(anchor);
    const detail = document.createElement("p");
    detail.textContent = description;
    if (!focused || !embed) card.append(heading, detail);
    if (expanded) {
      if (!focused || !embed) card.append(anchor);
      if (embed) {
        const frame = document.createElement("iframe");
        frame.title = name;
        frame.src = href;
        card.append(frame);
      } else {
        const message = document.createElement("small");
        message.textContent =
          "MinIO requires a top-level window for its console.";
        card.append(message);
      }
    }
    directory.append(card);
  }
}

async function init() {
  const response = await fetch("/config");
  if (!response.ok) throw new Error();
  const config = await response.json();
  function url(key, path = "/") {
    const dest = new URL(path, location.origin);
    dest.port = config[key];
    return dest.href;
  }
  const services = [
    [
      "Replay controller",
      "Window, speed and delivery controls",
      "/replay",
      true,
    ],
    [
      "Grafana",
      "Live weather dashboard",
      url("GRAFANA_PORT", "/d/weather-live"),
      true,
    ],
    [
      "Redpanda Console",
      "Kafka topics, messages and consumer lag",
      url("KAFKA_UI_PORT"),
      true,
    ],
    [
      "Airflow",
      "Batch runs, dbt results and task logs",
      url("AIRFLOW_UI_PORT"),
      true,
    ],
    [
      "MinIO Console",
      "Raw observations and published reports",
      url("MINIO_CONSOLE_PORT"),
      false,
    ],
    [
      "ClickHouse",
      "SQL queries on live observations",
      url("CLICKHOUSE_HTTP_PORT", "/play"),
      true,
    ],
    [
      "Gateway API",
      "Reading contract and interactive API docs",
      url("GATEWAY_PORT", "/docs"),
      true,
    ],
  ];
  document.querySelector("#db").textContent =
    location.hostname +
    ":" +
    config.POSTGRES_PORT +
    " · " +
    config.POSTGRES_DB +
    " · user " +
    config.POSTGRES_USER +
    " · password from POSTGRES_PASSWORD in .env";
  for (const [name] of services) picker.add(new Option(name, name));
  const saved = history.state;
  if (services.some(([name]) => name === saved?.service))
    picker.value = saved.service;
  function switchView(mode) {
    history.replaceState({ mode, service: picker.value }, "");
    render(services, mode);
  }
  for (const button of [links, single, all])
    button.onclick = () => switchView(button.id);
  picker.onchange = () => {
    switchView("single");
    const [, , href, embed] = services[picker.selectedIndex];
    if (!embed) window.open(href, "_blank", "popup,noopener");
  };
  switchView(["single", "all"].includes(saved?.mode) ? saved.mode : "links");
}
init().catch(() => {
  const alert = document.querySelector("[role=alert]");
  alert.hidden = false;
  alert.textContent = "Could not load the service directory. Reload to retry.";
});
