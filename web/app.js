const FIELD_TYPES = {
  Transaction_ID: "text", Order_ID: "text", Customer_ID: "text", Customer_Name: "text",
  Customer_Age: "number", Customer_Gender: "text", Customer_Segment: "text", Order_Date: "date",
  Order_Time: "time", Sales_Channel: "text", Store_ID: "text", Store_Name: "text", Country: "text",
  Region: "text", City: "text", Product_ID: "text", Product_Name: "text", Product_Category: "text",
  Product_Subcategory: "text", Quantity: "number", Unit_Price: "number", Discount_Percentage: "number",
  Sales_Amount: "number", Cost_Amount: "number", Profit: "number", Payment_Method: "text",
  Order_Status: "text", Shipping_Method: "text", Delivery_Days: "number", Return_Flag: "text",
  Return_Reason: "text", Sales_Representative: "text", Promotion_Code: "text",
  Customer_Rating: "number", Inventory_Level: "number", Order_Year: "number"
};
const FIELD_LABELS = {
  Transaction_ID: "Transaction ID", Order_ID: "Order ID", Customer_ID: "Customer ID",
  Customer_Name: "Customer name", Customer_Age: "Customer age", Customer_Gender: "Customer gender",
  Customer_Segment: "Customer segment", Order_Date: "Order date", Order_Time: "Order time",
  Sales_Channel: "Sales channel", Store_ID: "Store ID", Store_Name: "Store name",
  Product_ID: "Product ID", Product_Name: "Product name", Product_Category: "Product category",
  Product_Subcategory: "Product subcategory", Unit_Price: "Unit price",
  Discount_Percentage: "Discount (%)", Sales_Amount: "Sales amount", Cost_Amount: "Cost amount",
  Return_Flag: "Returned?", Return_Reason: "Return reason", Sales_Representative: "Sales representative",
  Promotion_Code: "Promotion code", Customer_Rating: "Customer rating",
  Inventory_Level: "Inventory level", Order_Year: "Order year", Delivery_Days: "Delivery days"
};
const FIELD_ORDER = Object.keys(FIELD_TYPES);

const elements = {
  records: document.querySelector("#records-body"),
  resultCount: document.querySelector("#result-count"),
  previousPage: document.querySelector("#previous-page"),
  nextPage: document.querySelector("#next-page"),
  pageStatus: document.querySelector("#page-status"),
  search: document.querySelector("#search"),
  scope: document.querySelector("#scope"),
  sqliteCount: document.querySelector("#sqlite-count"),
  mongodbCount: document.querySelector("#mongodb-count"),
  connection: document.querySelector("#connection-label"),
  replicationDescription: document.querySelector("#replication-description"),
  replicationToggle: document.querySelector("#replication-toggle"),
  syncBadge: document.querySelector("#sync-badge"),
  syncBadgeLabel: document.querySelector("#sync-badge-label"),
  syncEvents: document.querySelector("#sync-events"),
  dialog: document.querySelector("#edit-dialog"),
  fields: document.querySelector("#edit-fields"),
  form: document.querySelector("#edit-form"),
  transaction: document.querySelector("#edit-transaction"),
  source: document.querySelector("#edit-source"),
  sourceLabel: document.querySelector("#source-label"),
  formNote: document.querySelector("#form-note"),
  error: document.querySelector("#edit-error"),
  save: document.querySelector("#save-edit"),
  toast: document.querySelector("#toast")
};

let activeRecord = null;
let replicationEnabled = true;
let currentPage = 1;
let recordsRequest = 0;
let debounceTimer = null;
let refreshTimer = null;

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (character) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
  })[character]);
}

function formatCurrency(value) {
  const amount = Number(value);
  return Number.isFinite(amount) ? new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }).format(amount) : "—";
}

function sourceMarkup(sources) {
  return `<span class="source-tags">${sources.map((source) =>
    `<span class="source-tag ${source}">${source === "mongodb" ? "MongoDB" : "SQLite"}</span>`
  ).join("")}</span>`;
}

async function loadRecords() {
  const requestId = ++recordsRequest;
  const params = new URLSearchParams({
    q: elements.search.value,
    scope: elements.scope.value,
    page: String(currentPage)
  });
  try {
    const response = await fetch(`/api/records?${params}`);
    const payload = await response.json();
    if (!response.ok) throw new Error(payload.error || "Could not load records.");
    if (requestId !== recordsRequest) return;
    renderRecords(payload);
  } catch (error) {
    if (requestId !== recordsRequest) return;
    elements.records.innerHTML = `<tr><td colspan="7" class="empty-state">${escapeHtml(error.message)}</td></tr>`;
    elements.resultCount.textContent = "Results unavailable";
    elements.pageStatus.textContent = "Page —";
    elements.previousPage.disabled = true;
    elements.nextPage.disabled = true;
  }
}

function renderRecords(payload) {
  const { records, total, page, page_size: pageSize } = payload;
  currentPage = page;
  const pageCount = Math.max(1, Math.ceil(total / pageSize));
  const firstResult = total ? (page - 1) * pageSize + 1 : 0;
  const lastResult = Math.min(page * pageSize, total);
  elements.resultCount.textContent = `${firstResult}–${lastResult} of ${total} records`;
  elements.pageStatus.textContent = `Page ${page} of ${pageCount}`;
  elements.previousPage.disabled = page <= 1;
  elements.nextPage.disabled = page >= pageCount;
  if (!records.length) {
    elements.records.innerHTML = '<tr><td colspan="7" class="empty-state">No matching records. Try another search.</td></tr>';
    return;
  }
  elements.records.innerHTML = records.map((record) => `
    <tr>
      <td>${escapeHtml(record.Transaction_ID)}</td>
      <td>${escapeHtml(record.Customer_Name)}</td>
      <td><div class="product-cell"><strong>${escapeHtml(record.Product_Name)}</strong><span>${escapeHtml(record.Product_Category)}</span></div></td>
      <td>${escapeHtml(record.Order_Date)}</td>
      <td>${formatCurrency(record.Sales_Amount)}</td>
      <td>${sourceMarkup(record.sources)}</td>
      <td><button class="edit-button" data-record-key="${escapeHtml(record.record_key)}" type="button">Edit</button></td>
    </tr>`).join("");
  elements.records.querySelectorAll(".edit-button").forEach((button) => {
    button.addEventListener("click", () => openEditor(records.find((item) => item.record_key === button.dataset.recordKey)));
  });
}

function openEditor(record) {
  activeRecord = record;
  elements.transaction.textContent = `${record.Transaction_ID} · ${record.record_key}`;
  elements.error.textContent = "";
  elements.source.value = record.sources.includes("sqlite") ? "sqlite" : "mongodb";
  updateReplicationControls();
  elements.fields.innerHTML = FIELD_ORDER.map((field) => {
    const type = FIELD_TYPES[field];
    const readonly = field === "Transaction_ID" ? "readonly" : "";
    const step = type === "number" ? 'step="any"' : "";
    return `<div class="field-control"><label for="field-${field}">${escapeHtml(FIELD_LABELS[field] || field.replaceAll("_", " "))}</label>
      <input id="field-${field}" name="${field}" type="${type}" value="${escapeHtml(record[field])}" ${step} ${readonly}></div>`;
  }).join("");
  elements.dialog.showModal();
}

function updateReplicationControls() {
  elements.source.disabled = !replicationEnabled;
  elements.sourceLabel.textContent = replicationEnabled
    ? "Simulate edit originating in"
    : "Edit source (auto-selected)";
  elements.formNote.textContent = replicationEnabled
    ? "Choose a source to demonstrate replication in either direction."
    : `Sync is paused. This edit will be saved to ${elements.source.selectedOptions[0].textContent} only until sync resumes.`;
  elements.save.textContent = replicationEnabled ? "Save & sync" : "Save changes";
}

async function saveRecord(event) {
  event.preventDefault();
  if (!activeRecord) return;
  const changes = {};
  for (const field of FIELD_ORDER) {
    if (field === "Transaction_ID") continue;
    const input = elements.form.elements.namedItem(field);
    const rawValue = input.value;
    changes[field] = FIELD_TYPES[field] === "number" && rawValue !== "" ? Number(rawValue) : rawValue;
    if (FIELD_TYPES[field] === "number" && rawValue !== "" && !Number.isFinite(changes[field])) {
      elements.error.textContent = `Enter a valid number for ${FIELD_LABELS[field] || field}.`;
      return;
    }
  }
  elements.save.disabled = true;
  elements.error.textContent = "";
  try {
    const response = await fetch(`/api/records/${encodeURIComponent(activeRecord.record_key)}?source=${elements.source.value}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(changes)
    });
    const payload = await response.json();
    if (!response.ok) throw new Error(payload.error || "Could not save this record.");
    elements.dialog.close();
    showToast(payload.message);
    await Promise.all([loadRecords(), loadStatus()]);
    clearInterval(refreshTimer);
    const currentRefreshTimer = setInterval(async () => {
      await Promise.all([loadRecords(), loadStatus()]);
    }, 1200);
    refreshTimer = currentRefreshTimer;
    setTimeout(() => clearInterval(currentRefreshTimer), 6000);
  } catch (error) {
    elements.error.textContent = error.message;
  } finally {
    elements.save.disabled = false;
  }
}

async function loadStatus() {
  try {
    const response = await fetch("/api/status");
    const status = await response.json();
    if (!response.ok) throw new Error(status.error || "Could not read database status.");
    elements.sqliteCount.textContent = status.sqlite_count;
    elements.mongodbCount.textContent = status.mongodb_count;
    document.querySelector("#storage-split").textContent =
      `${status.sqlite_only_count} · ${status.mongodb_only_count} · ${status.shared_count}`;
    elements.connection.textContent = "SQLite + MongoDB connected";
    replicationEnabled = status.replication_enabled;
    elements.replicationToggle.textContent = replicationEnabled ? "Pause sync" : "Resume sync";
    elements.replicationToggle.setAttribute("aria-pressed", String(replicationEnabled));
    elements.replicationDescription.textContent = replicationEnabled
      ? "Automatic · last write wins"
      : "Paused · edits wait to sync";
    elements.syncBadge.classList.toggle("paused", !replicationEnabled);
    elements.syncBadgeLabel.textContent = replicationEnabled
      ? `Active · checks every ${status.sync_interval_seconds} second${status.sync_interval_seconds === 1 ? "" : "s"}`
      : "Paused · edits are queued";
    updateReplicationControls();
    if (status.recent_syncs.length) {
      elements.syncEvents.innerHTML = status.recent_syncs.map((event) => `
        <div class="sync-event"><span class="sync-arrow">↔</span><div>
          <strong>${escapeHtml(event.direction)}</strong>
          <span>${escapeHtml(event.transaction_id)} · ${escapeHtml(event.record_key)} · ${new Date(event.occurred_at).toLocaleTimeString()}</span>
        </div></div>`).join("");
    }
  } catch (error) {
    elements.connection.textContent = "Database connection error";
    elements.connection.title = error.message;
  }
}

async function toggleReplication() {
  const enabled = !replicationEnabled;
  elements.replicationToggle.disabled = true;
  try {
    const response = await fetch("/api/replication", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled })
    });
    const payload = await response.json();
    if (!response.ok) throw new Error(payload.error || "Could not update replication.");
    await loadStatus();
    showToast(payload.message);
    if (enabled) await loadRecords();
  } catch (error) {
    showToast(error.message);
  } finally {
    elements.replicationToggle.disabled = false;
  }
}

function showToast(message) {
  elements.toast.textContent = message;
  elements.toast.classList.add("show");
  setTimeout(() => elements.toast.classList.remove("show"), 2800);
}

elements.search.addEventListener("input", () => {
  currentPage = 1;
  clearTimeout(debounceTimer);
  debounceTimer = setTimeout(loadRecords, 180);
});
elements.scope.addEventListener("change", () => {
  currentPage = 1;
  loadRecords();
});
elements.previousPage.addEventListener("click", () => {
  if (currentPage > 1) {
    currentPage -= 1;
    loadRecords();
  }
});
elements.nextPage.addEventListener("click", () => {
  currentPage += 1;
  loadRecords();
});
elements.replicationToggle.addEventListener("click", toggleReplication);
elements.form.addEventListener("submit", saveRecord);
document.querySelector("#close-dialog").addEventListener("click", () => elements.dialog.close());
document.querySelector("#cancel-edit").addEventListener("click", () => elements.dialog.close());
elements.dialog.addEventListener("click", (event) => {
  if (event.target === elements.dialog) elements.dialog.close();
});

loadRecords();
loadStatus();
setInterval(loadStatus, 2500);
