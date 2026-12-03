// FR-20 altitude history: mean altitude (km) against element-set epoch, one point
// per epoch, oldest first. A single series, so one hue and no legend; the table
// under the chart is the text view. Colours come from the CSS tokens.
//
// The x axis is linear in milliseconds with formatted ticks, so no Chart.js date
// adapter is needed.
(function () {
  const rows = JSON.parse(document.getElementById("history-data").textContent);
  if (!rows.length) return;

  const css = getComputedStyle(document.documentElement);
  const token = (name, fallback) => css.getPropertyValue(name).trim() || fallback;
  const series = token("--series-1", "#2a78d6");
  const ink = token("--ink", "#0b0b0b");
  const muted = token("--muted", "#898781");
  const grid = token("--grid", "#e1e0d9");

  const points = rows
    .filter((r) => r.alt !== null && r.alt !== undefined)
    .map((r) => ({ x: Date.parse(r.epoch), y: r.alt }));
  if (!points.length) return;

  const xs = points.map((p) => p.x);
  const span = Math.max(...xs) - Math.min(...xs);
  const pad = span ? span * 0.03 : 12 * 3600 * 1000; // a lone point sits mid-axis
  const fmt = new Intl.DateTimeFormat(undefined, {
    month: "short", day: "numeric", ...(span < 3 * 86400000 ? { hour: "2-digit", minute: "2-digit" } : {}),
    timeZone: "UTC",
  });
  const full = new Intl.DateTimeFormat(undefined, {
    year: "numeric", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit",
    timeZone: "UTC",
  });

  new Chart(document.getElementById("altitude-chart"), {
    type: "line",
    data: {
      datasets: [
        {
          label: "Mean altitude (km)",
          data: points,
          borderColor: series,
          backgroundColor: series,
          borderWidth: 2,
          pointRadius: points.length > 60 ? 0 : 3,
          pointHoverRadius: 5,
          tension: 0,
        },
      ],
    },
    options: {
      maintainAspectRatio: false,
      parsing: false,
      plugins: {
        legend: { display: false },
        tooltip: {
          displayColors: false,
          callbacks: {
            title: (items) => full.format(items[0].parsed.x) + " UTC",
            label: (item) => item.parsed.y.toFixed(2) + " km",
          },
        },
      },
      scales: {
        x: {
          type: "linear",
          min: Math.min(...xs) - pad,
          max: Math.max(...xs) + pad,
          border: { color: grid },
          grid: { display: false },
          ticks: { color: muted, maxTicksLimit: 6, callback: (v) => fmt.format(v) },
          title: { display: true, text: "Element-set epoch (UTC)", color: muted },
        },
        y: {
          border: { display: false },
          grid: { color: grid, drawTicks: false },
          ticks: { color: ink, padding: 6, callback: (v) => v + " km" },
          grace: "5%",
        },
      },
    },
  });
})();
