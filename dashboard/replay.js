const select = (s) => document.querySelector(s);
const buttons = [...document.querySelectorAll("[data-command]")];
const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
const date = new Intl.DateTimeFormat("en-US", {
  timeZone: zone,
  month: "short",
  day: "numeric",
  year: "numeric",
});
const clock = new Intl.DateTimeFormat("en-US", {
  timeZone: zone,
  hour: "numeric",
  minute: "2-digit",
  timeZoneName: "short",
});
let state;
let busy = false;
let generation = 0;
let editingRate = false;
let commandError = "";
const rate = select("#rate");
rate.oninput = () => {
  editingRate = true;
};

function observation(selector, stamp) {
  const box = select(selector);
  if (!stamp) {
    box.textContent = "—";
    return;
  }
  const moment = new Date(stamp);
  const detail = document.createElement("small");
  detail.textContent = zone + " · " + stamp;
  box.replaceChildren(
    date.format(moment) + " · " + clock.format(moment),
    detail,
  );
}
function showError(message) {
  const alert = select("[role=alert]");
  alert.hidden = !message;
  alert.textContent = message || "";
}
function controls() {
  for (const button of buttons) {
    const cmd = button.dataset.command;
    const allowed =
      state &&
      (cmd === "pause"
        ? state.state === "running"
        : cmd === "start"
          ? state.state !== "running"
          : state.state === "paused");
    button.disabled = busy || !allowed;
  }
}
function render(s) {
  if (!state || s.replay_key !== state.replay_key) {
    const inputValue = (v) =>
      v
        ? new Date(
            v.length === 10
              ? v + "T00:00Z"
              : /[zZ]|[+-]\d\d:\d\d$/.test(v)
                ? v
                : v + "Z",
          )
            .toISOString()
            .slice(0, 16)
        : "";
    select("#start").value = inputValue(s.window_start);
    select("#end").value = inputValue(s.window_end);
  }
  state = s;
  if (!editingRate) rate.value = s.rate;
  select("[data-state]").textContent = {
    running: "Running",
    paused: "Stopped",
    complete: "Complete",
  }[s.state];
  select("#active-window").textContent =
    "Active · " +
    s.window_start +
    " to " +
    (s.window_end || "end of file") +
    " (UTC, end exclusive)";
  observation("[data-next]", s.next_event_time);
  observation("[data-last]", s.last_event_time);
  showError(s.error || commandError);
  controls();
}
async function refresh() {
  if (busy) return;
  const current = ++generation;
  try {
    const response = await fetch("/api/status");
    if (!response.ok) throw new Error("Replay controller unavailable");
    const data = await response.json();
    if (current === generation) render(data);
  } catch (error) {
    if (current === generation) {
      state = null;
      controls();
      showError(error.message);
    }
  }
}
for (const button of buttons)
  button.onclick = async () => {
    const cmd = button.dataset.command;
    const query = new URLSearchParams();
    if (cmd === "start" || cmd === "resume") {
      if (!Number.isFinite(rate.valueAsNumber) || rate.valueAsNumber <= 0) {
        commandError = "Enter a speed greater than zero.";
        showError(commandError);
        return;
      }
      query.set("rate", rate.value);
      if (cmd === "start") {
        if (!select("#start").reportValidity()) return;
        query.set("start", select("#start").value + "Z");
        query.set(
          "end",
          select("#end").value ? select("#end").value + "Z" : "",
        );
      }
    }
    commandError = "";
    busy = true;
    ++generation;
    controls();
    try {
      const response = await fetch("/api/" + cmd + "?" + query, {
        method: "POST",
      });
      const data = await response.json();
      if (response.ok) editingRate = false;
      if (data.state) render(data);
      else {
        commandError = data.error || "Command failed";
        showError(commandError);
      }
    } catch (error) {
      commandError = error.message;
      showError(commandError);
    } finally {
      busy = false;
      controls();
    }
  };
controls();
(async function poll() {
  await refresh();
  setTimeout(poll, 650);
})();
