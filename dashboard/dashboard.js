const directory = document.querySelector("#services");
const links = document.querySelector("#links");
const all = document.querySelector("#all");

function render(services, expanded) {
  links.setAttribute("aria-pressed", String(!expanded));
  all.setAttribute("aria-pressed", String(expanded));
  directory.classList.toggle("grid", expanded);
  directory.replaceChildren();
  for (const [name, description, href, embed] of services) {
    const card = document.createElement("article");
    const heading = document.createElement("h2");
    const anchor = document.createElement("a");
    anchor.href = href;
    anchor.target = "_blank";
    anchor.rel = "noopener";
    anchor.textContent = expanded ? "Open in new tab" : name;
    if (expanded) heading.textContent = name;
    else heading.append(anchor);
    const detail = document.createElement("p");
    detail.textContent = description;
    card.append(heading, detail);
    if (expanded) {
      card.append(anchor);
      if (embed) {
        const frame = document.createElement("iframe");
        frame.title = name;
        frame.src = href;
        card.append(frame);
      } else {
        const message = document.createElement("small");
        message.textContent = "Open the console in its own tab to sign in.";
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
  links.onclick = () => render(services, false);
  all.onclick = () => render(services, true);
  render(services, false);
}
init().catch(() => {
  const alert = document.querySelector("[role=alert]");
  alert.hidden = false;
  alert.textContent = "Could not load the service directory. Reload to retry.";
});
