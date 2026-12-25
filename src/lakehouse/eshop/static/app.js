import { categories, describe, picture } from "./art.js";

const $ = (id) => document.getElementById(id);
const euros = new Intl.NumberFormat("fr-FR", { style: "currency", currency: "EUR" });
const number = new Intl.NumberFormat("fr-FR");
const dayName = new Intl.DateTimeFormat("fr-FR", { day: "numeric", month: "long", timeZone: "UTC" });
const PAGE = 12;

const basket = new Map(); // product id -> quantity
let products = [];
let customers = [];
let filter = null;
let shown = PAGE;
let followed = null; // order id chosen by the visitor, else the newest
let state = null;
let batch = null;

// --- Server ---------------------------------------------------------------

async function call(path, body) {
  const options = body && {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  };
  let response;
  try {
    response = await fetch(path, options);
  } catch {
    throw new Error("La boutique ne répond pas. Vérifie que le service eshop tourne.");
  }
  const answer = await response.json();
  if (!response.ok) throw new Error(answer.error);
  return answer;
}

let toastTimer;
function toast(text, isError = false) {
  const box = $("toast");
  box.textContent = text;
  box.classList.toggle("error", isError);
  box.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { box.hidden = true; }, isError ? 7000 : 4000);
}

async function attempt(button, action) {
  button.disabled = true;
  try {
    await action();
  } catch (error) {
    toast(error.message, true);
  } finally {
    button.disabled = false;
    drawBasket();
    drawBatch();
  }
}

function element(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

// --- Shop front -----------------------------------------------------------

function drawFilters() {
  const choices = [[null, { label: "Tout" }], ...Object.entries(categories)];
  $("filters").replaceChildren(...choices.map(([key, { label, color }]) => {
    const button = element("button", "", label);
    button.type = "button";
    if (color) button.style.setProperty("--tone", color);
    button.setAttribute("aria-pressed", String(filter === key));
    button.onclick = () => { filter = key; shown = PAGE; drawFilters(); drawShelf(); };
    return button;
  }));
}

function drawShelf() {
  const matching = products.filter((product) => !filter || product.category === filter);
  $("shelf").replaceChildren(...matching.slice(0, shown).map((product) => {
    const { label } = describe(product);
    const card = element("button", "product");
    card.type = "button";
    card.dataset.id = product.product_id;
    card.innerHTML = picture(product); // built from our own constants
    const about = element("span", "about");
    about.append(
      element("span", "name", label),
      element("span", "brand-name", product.name),
      element("span", "price", euros.format(product.unit_price)),
    );
    card.append(about);
    card.onclick = () => {
      basket.set(product.product_id, Math.min(20, (basket.get(product.product_id) ?? 0) + 1));
      drawBasket();
    };
    const item = element("li");
    item.append(card);
    return item;
  }));
  $("more").hidden = matching.length <= shown;
  drawBasket();
}

function drawBasket() {
  let total = 0;
  let count = 0;
  for (const [id, quantity] of basket) {
    total += quantity * Number(products.find((product) => product.product_id === id).unit_price);
    count += quantity;
  }
  $("total").textContent = count ? euros.format(total) : "Panier vide";
  $("count").textContent = count ? `${count} article${count > 1 ? "s" : ""}` : "Choisis un produit";
  $("buy").disabled = !count;
  $("empty").hidden = !count;
  for (const card of document.querySelectorAll(".product")) {
    const quantity = basket.get(card.dataset.id);
    if (quantity) card.dataset.count = quantity;
    else delete card.dataset.count;
    card.setAttribute("aria-label", `${card.innerText.replaceAll("\n", ", ")}${quantity ? `, ${quantity} dans le panier` : ""}`);
  }
}

// --- Journey of an order --------------------------------------------------

const RULES = {
  order_items_valid: "quantité nulle ou négative",
  total_amount_valid: "montant négatif",
};

function delay(from, to) {
  const seconds = Math.max(0, Math.round((new Date(to) - new Date(from)) / 1000));
  return seconds < 60 ? `+${seconds} s` : `+${Math.floor(seconds / 60)} min ${String(seconds % 60).padStart(2, "0")}`;
}

function step(title, text, status, time) {
  const item = element("li", status);
  const head = element("div", "head", title);
  if (time) head.append(element("span", "", time));
  item.append(head, element("p", "", text));
  return item;
}

function drawJourney() {
  const orders = state?.orders ?? [];
  const order = orders.find((o) => o.order_id === followed) ?? orders[0];
  const picker = $("orders");
  picker.hidden = orders.length < 2;
  if (document.activeElement !== picker) {
    picker.replaceChildren(...orders.map((o) => {
      const at = new Date(o.placed_at).toLocaleTimeString("fr-FR");
      return new Option(`${at}, ${euros.format(o.total)}`, o.order_id, false, o === order);
    }));
  }
  $("cancel").hidden = !order || Boolean(order.rejected_at) || order.cancel_requested;

  const list = element("ol", "steps");
  if (!order) {
    list.append(
      step("Kafka", "Reçoit la commande sous forme d'événement.", ""),
      step("Bronze", "Garde l'événement brut, tel qu'il est arrivé.", ""),
      step("Silver", "Vérifie, nettoie et retire les doublons.", ""),
      step("Gold", "Calcule les chiffres utiles au métier.", ""),
    );
    $("journey").replaceChildren(element("p", "", "Passe une commande pour la voir avancer ici."), list);
    return;
  }

  const since = (at) => at && delay(order.placed_at, at);
  const status = (at, previous) => (at ? "done" : previous && !order.rejected_at ? "now" : "");
  const { topic, partition, offset } = order.kafka;
  list.append(
    step("Kafka", `Événement no ${offset} de la partition ${partition}, sujet ${topic}.`, "done", since(order.kafka.at)),
    step("Bronze", order.bronze_at ? "Spark a copié l'événement brut, sans rien changer." : "Spark lit Kafka par petits groupes. L'événement attend le prochain.",
      status(order.bronze_at, true), since(order.bronze_at)),
  );
  if (order.rejected_at) {
    const reasons = order.reasons.map((reason) => RULES[reason] ?? reason).join(", ");
    list.append(step("Refusée avant Silver", `Raison : ${reasons}. Elle est gardée dans governance.rejected_records et dans le sujet lakehouse.dlq.`,
      "failed", since(order.rejected_at)));
  } else {
    let silver = "Spark vérifie les règles de qualité et cherche les doublons.";
    if (order.silver_at) silver = "Commande valide, ajoutée à la table silver.orders.";
    if (order.cancel_requested) silver = order.silver_status === "cancelled" ? "Commande annulée dans silver.orders." : "L'annulation est partie dans Kafka et suit le même chemin.";
    list.append(
      step("Silver", silver, status(order.silver_at, order.bronze_at), since(order.silver_at)),
      step("Gold", order.gold_at ? "Comptée dans gold.orders_per_minute, visible dans le tableau de bord." : "Les ventes de cette minute seront recalculées.",
        status(order.gold_at, order.silver_at), since(order.gold_at)),
    );
  }
  $("journey").replaceChildren(list);
}

// --- Tables ---------------------------------------------------------------

const LAYERS = [
  ["bronze", "Bronze", "événements bruts reçus"],
  ["silver", "Silver", "commandes valides"],
  ["gold", "Gold", "commandes comptées par minute"],
  ["rejected", "Refusées", "lignes mises de côté"],
];

function drawLayers() {
  const box = $("layers");
  if (!box.children.length) {
    box.replaceChildren(...LAYERS.map(([key, title, text]) => {
      const cell = element("div");
      cell.id = `layer-${key}`;
      const name = element("dt", "", title);
      name.append(document.createElement("br"), element("small", "", text));
      cell.append(name, element("dd", "", "0"));
      return cell;
    }));
  }
  for (const [key] of LAYERS) {
    const cell = $(`layer-${key}`);
    const value = number.format(state?.layers[key]?.rows ?? 0);
    const field = cell.querySelector("dd");
    if (field.textContent === value) continue;
    const first = field.textContent === "0";
    field.textContent = value;
    if (first) continue;
    cell.classList.add("moved");
    setTimeout(() => cell.classList.remove("moved"), 900);
  }
}

// --- Batch ----------------------------------------------------------------

const TASKS = [
  ["prepare_landing_files", "Fichiers déposés", "Les fichiers arrivent dans le dossier landing."],
  ["bronze", "Bronze", "Copie des fichiers, sans rien changer."],
  ["silver", "Silver", "Types, règles de qualité et doublons."],
  ["gold", "Gold", "Recalcul des tables du tableau de bord."],
  ["report", "Bilan", "Vérifie qu'aucune étape ne manque."],
];
const FILES = { customers: "Clients", products: "Produits", orders: "Commandes", order_items: "Lignes de commande", payments: "Paiements" };

const busy = () => Boolean(batch && (["running", "queued"].includes(batch.state) || batch.waiting));

function taskText(task, text) {
  const result = batch.result;
  if (task === "silver") {
    const steps = Object.keys(FILES).map((entity) => result[`silver_${entity}`]).filter(Boolean);
    if (steps.length) {
      const sum = (key) => steps.reduce((total, item) => total + item[key], 0);
      return `${number.format(sum("written"))} lignes valides, ${number.format(sum("rejected"))} refusées.`;
    }
  }
  if (task === "gold") {
    const count = Object.keys(result).filter((name) => name.startsWith("gold_")).length;
    if (count) return `${count} table${count > 1 ? "s" : ""} sur 5 recalculée${count > 1 ? "s" : ""}.`;
  }
  return text;
}

function drawBatch() {
  $("drop-button").disabled = busy();
  $("drop-button").textContent = busy() ? "Lot en cours" : "Déposer un lot";
  if (!batch) return;
  const list = element("ol", "steps");
  for (const [task, title, text] of TASKS) {
    const { state: status, seconds } = batch.tasks[task] ?? {};
    const look = { success: "done", running: "now", queued: "now", scheduled: "now", up_for_retry: "now", failed: "failed", upstream_failed: "failed" }[status] ?? "";
    const item = step(title, status === "up_for_retry" ? "Échec, nouvel essai dans un instant." : status === "failed" ? "Échec. Le détail est dans Airflow." : taskText(task, text),
      look, status === "success" ? `${Math.round(seconds)} s` : "");
    const files = Object.entries(batch.files);
    if (task === "prepare_landing_files" && files.length) {
      const table = element("ul", "files");
      table.append(...files.map(([entity, info]) => {
        const line = element("li", "", FILES[entity]);
        line.append(element("span", "", `${number.format(info.rows)} lignes`));
        return line;
      }));
      item.append(table);
    }
    list.append(item);
  }
  let title = "Dernier lot";
  if (batch.batch_date) title = `Lot jusqu'au ${dayName.format(new Date(batch.batch_date))}`;
  if (batch.waiting) title += batch.state === "queued" ? ", en attente" : ", un autre attend";
  const finished = batch.state === "success" ? "Terminé. L'onglet Business du tableau de bord est à jour." : "";
  $("batch").replaceChildren(element("p", "", [title + ".", finished].join(" ")), list);
}

// --- Dashboard ------------------------------------------------------------

async function showView() {
  const board = location.hash === "#tableau";
  $("shop").hidden = board;
  $("board").hidden = !board;
  for (const link of document.querySelectorAll(".views a")) {
    if ((link.dataset.view === "board") === board) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  if (board) await openBoard();
}

async function openBoard() {
  const frame = $("board-frame");
  if (frame.src) return;
  const { url } = await call("/api/dashboard").catch(() => ({ url: null }));
  if (url) {
    frame.src = `${url}#refresh=60&bordered=false&titled=false`;
    frame.hidden = false;
    $("board-wait").hidden = true;
  } else if (location.hash === "#tableau") {
    setTimeout(openBoard, 5000);
  }
}

// --- Start ----------------------------------------------------------------

async function every(milliseconds, action) {
  for (;;) {
    if (!document.hidden) await action().catch(() => {});
    await new Promise((resolve) => { setTimeout(resolve, milliseconds); });
  }
}

async function refreshState() {
  state = await call("/api/state");
  const chosen = document.querySelector(`.traffic input[value="${state.traffic}"]`);
  if (chosen) chosen.checked = true;
  drawJourney();
  drawLayers();
}

async function refreshBatch() {
  batch = await call("/api/batch");
  drawBatch();
}

$("more").onclick = () => { shown += PAGE; drawShelf(); };
$("empty").onclick = () => { basket.clear(); drawBasket(); };
$("orders").onchange = (event) => { followed = event.target.value; event.target.blur(); drawJourney(); };

$("basket").onsubmit = (event) => {
  event.preventDefault();
  attempt($("buy"), async () => {
    const refused = $("method").value === "refused";
    const order = await call("/api/orders", {
      customer_id: $("customer").value,
      method: refused ? "card" : $("method").value,
      payment_accepted: !refused,
      items: [...basket].map(([product_id, quantity]) => ({ product_id, quantity })),
    });
    basket.clear();
    followed = order.order_id;
    toast(`Commande de ${euros.format(order.total)} envoyée dans Kafka.`);
    await refreshState();
  });
};

$("cancel").onclick = () => attempt($("cancel"), async () => {
  const order = state.orders.find((o) => o.order_id === followed) ?? state.orders[0];
  await call("/api/orders/cancel", { order_id: order.order_id });
  toast("Annulation envoyée dans Kafka.");
  await refreshState();
});

$("invalid").onclick = () => attempt($("invalid"), async () => {
  const order = await call("/api/orders/invalid", {});
  followed = order.order_id;
  toast("Commande invalide envoyée. Elle doit être refusée avant Silver.");
  await refreshState();
});

$("drop").onsubmit = (event) => {
  event.preventDefault();
  attempt($("drop-button"), async () => {
    const run = await call("/api/batch", { days: Number($("days").value) });
    toast(`Lot jusqu'au ${dayName.format(new Date(run.batch_date))} confié à Airflow.`);
    await refreshBatch();
  });
};

for (const input of document.querySelectorAll(".traffic input")) {
  input.onchange = () => call("/api/traffic", { rate: Number(input.value) }).catch((error) => toast(error.message, true));
}

window.addEventListener("hashchange", showView);

const SEGMENTS = { consumer: "particulier", business: "entreprise", premium: "premium" };
({ products, customers } = await call("/api/catalog"));
$("customer").append(...customers.map((c) => new Option(`${c.first_name} ${c.last_name}, ${SEGMENTS[c.segment]}`, c.customer_id)));
drawFilters();
drawShelf();
drawJourney();
drawLayers();
showView();
every(2000, refreshState);
every(4000, refreshBatch);
