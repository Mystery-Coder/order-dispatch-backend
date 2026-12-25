const el = (id) => document.getElementById(id);
const kitchen = { lat: 12.9703, lng: 77.592 };
const destination = { lat: 12.9749, lng: 77.597 };
const initialFix = { lat: 12.9662, lng: 77.587 };
const actions = ["ready", "offer", "pickup", "deliver", "ask"];
let session;

el("api").value = new URLSearchParams(location.search).get("api") ??
  (location.pathname === "/demo/" ? location.origin : (localStorage.getItem("tomato-api") ?? ""));

function event(text) {
  const row = document.createElement("li");
  const time = document.createElement("time");
  time.textContent = new Date().toLocaleTimeString();
  row.append(time, document.createTextNode(text));
  el("events").prepend(row);
  if (el("events").children.length > 7) el("events").lastChild.remove();
}

async function api(run, path, { method = "GET", actor, body, headers = {} } = {}) {
  if (actor) headers.Authorization = `Bearer ${run.actors[actor].token}`;
  if (body !== undefined) headers["Content-Type"] = "application/json";
  const response = await fetch(run.base + path, {
    method, headers, signal: run.stop.signal,
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok) {
    const detail = await response.json().catch(() => null);
    throw new Error(detail?.error?.message ?? `API returned ${response.status}`);
  }
  return response;
}

function showOrder(order) {
  el("status").textContent = order.status.replaceAll("_", " ");
  if (order.status === "DELIVERED") el("eta").textContent = "Arrived";
}

function redrawTracking(snapshot) {
  showOrder(snapshot.order);
  const pin = el("rider");
  if (snapshot.location) {
    const { lat, lng } = snapshot.location;
    const x = Math.max(20, Math.min(620, 96 + 444 * (lng - initialFix.lng) / (destination.lng - initialFix.lng)));
    const y = Math.max(30, Math.min(315, 272 - 184 * (lat - initialFix.lat) / (destination.lat - initialFix.lat)));
    pin.setAttribute("transform", `translate(${x} ${y})`);
    pin.setAttribute("visibility", "visible");
  } else if (snapshot.order.status !== "DELIVERED") {
    pin.setAttribute("visibility", "hidden");
  }
  if (snapshot.order.status !== "DELIVERED") {
    el("eta").textContent = snapshot.location_stale ? "Location stale" :
      snapshot.eta_seconds == null ? "—" : `${Math.max(1, Math.ceil(snapshot.eta_seconds / 60))} min`;
  }
}

async function track(run) {
  let revision;
  try {
    while (!run.stop.signal.aborted) {
      const headers = revision ? { "Last-Event-ID": revision } : {};
      const response = await api(run, `/api/orders/${run.order}/track`, { actor: "customer", headers });
      el("stream").textContent = "● LIVE / SSE";
      let buffer = "";
      for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
        buffer += chunk;
        let end;
        while ((end = buffer.indexOf("\n\n")) !== -1) {
          const frame = buffer.slice(0, end);
          buffer = buffer.slice(end + 2);
          const match = /(?:^|\n)id: (.+)/.exec(frame);
          if (match) revision = match[1];
          const payload = /(?:^|\n)data: (.+)/.exec(frame);
          if (!payload) continue;
          const data = JSON.parse(payload[1]);
          if (data.order) redrawTracking(data);
        }
      }
      el("stream").textContent = "○ RECONNECTING";
      await delay(1500);
    }
  } catch (error) {
    if (!run.stop.signal.aborted) {
      el("stream").textContent = "○ OFFLINE";
      event(`Tracking: ${error.message}`);
    }
  }
}

const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));
const riderPath = (run) => `/api/riders/${run.actors.rider.id}`;

async function waitForOffer(run) {
  const cutoff = Date.now() + 40000;
  while (!run.stop.signal.aborted && Date.now() < cutoff) {
    const response = await api(run, `${riderPath(run)}/offers`, { actor: "rider" });
    const { offers } = await response.json();
    const offer = offers.find((candidate) => candidate.order_id === run.order);
    if (offer) {
      run.offer = offer.offer_id;
      el("offer").disabled = false;
      event("Offer received. The rider has 30 seconds to accept.");
      return;
    }
    await delay(1000);
  }
  if (!run.stop.signal.aborted) throw new Error("No offer yet. Check that the dispatch worker is running.");
}

async function status(run, actor, value) {
  const response = await api(run, `/api/orders/${run.order}/status`, {
    method: "POST", actor, body: { status: value },
  });
  showOrder(await response.json());
  event(value.replaceAll("_", " "));
}

async function ping(run) {
  const end = run.pickedUp ? destination : kitchen;
  const fraction = Math.min(1, ++run.steps / 4);
  run.fix = {
    lat: run.startFix.lat + (end.lat - run.startFix.lat) * fraction,
    lng: run.startFix.lng + (end.lng - run.startFix.lng) * fraction,
  };
  await api(run, `${riderPath(run)}/location`, { method: "POST", actor: "rider", body: run.fix });
}

el("connect").addEventListener("submit", async (e) => {
  e.preventDefault();
  let address;
  try {
    address = new URL(el("api").value);
    if (!["http:", "https:"].includes(address.protocol)) throw new Error();
  } catch {
    el("notice").textContent = "Enter a valid HTTP or HTTPS API address.";
    return;
  }
  session?.stop.abort();
  clearInterval(session?.timer);
  const run = { base: address.origin, stop: new AbortController(), steps: 0, startFix: initialFix, fix: initialFix };
  session = run;
  actions.forEach((action) => { el(action).disabled = true; });
  el("start").disabled = true;
  el("events").replaceChildren();
  el("answer").textContent = "";
  el("stream").textContent = "○ CONNECTING";
  el("rider").setAttribute("visibility", "hidden");
  el("status").textContent = el("eta").textContent = "—";
  el("notice").textContent = "Creating an isolated demo session…";
  try {
    run.actors = await (await api(run, "/api/demo/actors", { method: "POST" })).json();
    const response = await api(run, "/api/orders", {
      method: "POST", actor: "customer", headers: { "Idempotency-Key": `demo-${run.actors.customer.id}` },
      body: { restaurant_id: run.actors.restaurant.id, destination, items: [{ sku: "pizza", quantity: 1 }] },
    });
    const order = await response.json();
    run.order = order.id;
    showOrder(order);
    event("Order placed through the customer API.");
    await api(run, `/api/demo/orders/${run.order}/pay`, { method: "POST", actor: "customer" });
    event("Mock payment recorded by the server.");
    await status(run, "restaurant", "ACCEPTED");
    localStorage.setItem("tomato-api", address.origin);
    void track(run);
    el("notice").textContent = `Session ready · ${order.id.slice(0, 8)}`;
    el("ready").disabled = el("ask").disabled = false;
  } catch (error) {
    el("notice").textContent = `Couldn’t start: ${error.message}`;
    el("stream").textContent = "○ OFFLINE";
  } finally {
    el("start").disabled = false;
  }
});

function bind(id, action) {
  el(id).addEventListener("click", async () => {
    const run = session;
    if (!run || run.stop.signal.aborted) return;
    el(id).disabled = true;
    try {
      await action(run);
    } catch (error) {
      if (run !== session) return;
      el("notice").textContent = error.message;
      el(id).disabled = false;
    }
  });
}

bind("ready", async (run) => {
  if (!run.ready) {
    await status(run, "restaurant", "READY");
    run.ready = true;
  }
  // Keep the rider online while waiting as well as during the route.
  run.timer ??= setInterval(() => {
    if (!run.stop.signal.aborted) {
      void ping(run).catch((error) => { if (!run.stop.signal.aborted) event(`Location: ${error.message}`); });
    }
  }, 5000);
  el("notice").textContent = "Waiting for the dispatch worker…";
  await waitForOffer(run);
  el("notice").textContent = "Offer ready. Switch to the Rider panel.";
});

bind("offer", async (run) => {
  try {
    await api(run, `${riderPath(run)}/offers/${run.offer}/accept`, { method: "POST", actor: "rider" });
  } catch (error) {
    event(error.message);
    await waitForOffer(run);
    return;
  }
  event("Rider assigned. Live position and ETA are now available.");
  el("pickup").disabled = false;
});

bind("pickup", async (run) => {
  await status(run, "rider", "PICKED_UP");
  run.pickedUp = true;
  run.startFix = run.fix;
  run.steps = 0;
  el("deliver").disabled = false;
});

bind("deliver", async (run) => {
  await status(run, "rider", "DELIVERED");
  clearInterval(run.timer);
  el("notice").textContent = "Delivery complete. Start a new session to replay.";
});

bind("ask", async (run) => {
  const response = await api(run, "/api/support/ask", {
    method: "POST", actor: "customer", body: { question: "Where is my order?", order_id: run.order },
  });
  el("answer").textContent = (await response.json()).answer;
  el("ask").disabled = false;
});
