/* Gold-backed analytics shipped inside the static, verified report. */
function toPaise(amount) {
  const value = String(amount);
  const [whole, fraction = ""] = value.replace(/^-/, "").split(".");
  const paise = BigInt(whole) * 100n + BigInt(fraction.padEnd(2, "0"));
  return value.startsWith("-") ? -paise : paise;
}

function renderAnalytics(gold) {
  const root = $("analytics");
  const filters = add(root, "div", "", "tools");
  const records = gold.decisions;
  function select(label, field) {
    const fieldLabel = add(filters, "label", label + " ");
    const input = add(fieldLabel, "select");
    input.add(new Option("All", ""));
    for (const value of [...new Set(records.map(r => r[field]).filter(Boolean))].sort()) {
      input.add(new Option(value, value));
    }
    input.onchange = drawAnalytics;
    return input;
  }
  const date = select("Date", "payment_date");
  const merchant = select("Merchant", "merchant_id");
  const method = select("Method", "payment_method");
  const summary = add(root, "div", "", "stats");
  const table = add(add(root, "div", "", "scroll"), "table");
  const header = add(add(table, "thead"), "tr");
  for (const title of ["Transaction", "Outcome", "Rule", "Exposure", "Reason"]) add(header, "th", title);
  const list = add(table, "tbody");
  const quality = add($("quality"), "div");
  for (const row of gold.quality) {
    line(quality, [row.source_topic, row.outcome, row.reason].filter(Boolean).join(" Â· "),
         fmt(row.unique_deliveries));
  }
  const trends = add(root, "div");
  add(trends, "h3", "Daily reconciliation");
  for (const day of gold.daily) {
    const rate = day.match_rate == null ? "â€”" : (100 * Number(day.match_rate)).toFixed(1) + "%";
    line(trends, (day.payment_date || "Unknown date") + " Â· " + (day.currency || "Unknown currency"),
         fmt(day.transactions) + " decisions Â· " + rate + " matched");
  }
  function drawAnalytics() {
    const selected = records.filter(r => (!date.value || r.payment_date === date.value) &&
      (!merchant.value || r.merchant_id === merchant.value) &&
      (!method.value || r.payment_method === method.value));
    const exposure = new Map();
    let unresolved = 0, matched = 0, excluded = 0, resolved = 0;
    for (const row of selected) {
      matched += row.outcome === "matched";
      excluded += row.outcome === "excluded";
      unresolved += ["exception", "pending"].includes(row.outcome);
      resolved += row.resolved;
      if (row.exposure != null && row.currency) {
        const paise = toPaise(row.exposure);
        exposure.set(row.currency, (exposure.get(row.currency) || 0n) + paise);
      }
    }
    summary.replaceChildren();
    const exposureText = [...exposure].map(([currency, paise]) => {
      const decimal = (paise < 0n ? -paise : paise).toString().padStart(3, "0");
      return currency + " " + (paise < 0n ? "-" : "") + decimal.slice(0, -2) + "." + decimal.slice(-2);
    }).join(" Â· ") || "â€”";
    const eligible = selected.length - excluded;
    for (const [label, value] of [["Match rate", eligible ? (100*matched/eligible).toFixed(1)+"%" : "â€”"],
      ["Open decisions", unresolved], ["Resolved in current decision", resolved], ["Exposure", exposureText]]) {
      const box = add(summary, "div");
      add(box, "small", label);
      add(box, "b", value);
    }
    list.replaceChildren();
    for (const row of selected.filter(r => r.outcome !== "matched" || r.resolved).slice(0, 100)) {
      const tr = add(list, "tr");
      const source = rows.find(r => r.payment.id === row.transaction_id);
      const cell = add(tr, "td");
      if (source) button(cell, row.transaction_id, () => trace(source), "link");
      else cell.textContent = row.transaction_id;
      for (const value of [row.outcome, row.rule, row.exposure == null ? "â€”" : row.currency + " " + row.exposure,
        row.reason]) add(tr, "td", value);
    }
  }
  drawAnalytics();
}
if (data.gold) renderAnalytics(data.gold);
