// Horizontal bars: comparing one magnitude across providers, so one hue and no
// legend. Values are labelled directly on the bars; the table below is the
// equivalent text view. Colours come from the CSS tokens.
(function () {
  const rows = JSON.parse(document.getElementById("provider-data").textContent);
  if (!rows.length) return;

  const css = getComputedStyle(document.documentElement);
  const token = (name, fallback) =>
    css.getPropertyValue(name).trim() || fallback;

  const series = token("--series-1", "#2a78d6");
  const ink = token("--ink", "#0b0b0b");
  const muted = token("--muted", "#898781");
  const grid = token("--grid", "#e1e0d9");

  // draws each value just past the end of its bar
  const valueLabels = {
    id: "valueLabels",
    afterDatasetsDraw(chart) {
      const { ctx } = chart;
      ctx.save();
      ctx.fillStyle = ink;
      ctx.font = "600 12px system-ui, -apple-system, 'Segoe UI', sans-serif";
      ctx.textBaseline = "middle";
      chart.getDatasetMeta(0).data.forEach((bar, i) => {
        ctx.fillText(String(rows[i].launches), bar.x + 8, bar.y);
      });
      ctx.restore();
    },
  };

  new Chart(document.getElementById("provider-chart"), {
    type: "bar",
    data: {
      labels: rows.map((r) => r.name || r._id),
      datasets: [
        {
          label: "Upcoming launches",
          data: rows.map((r) => r.launches),
          backgroundColor: series,
          // round only the data end of the bar
          borderRadius: { topLeft: 0, bottomLeft: 0, topRight: 4, bottomRight: 4 },
          borderSkipped: false,
          barPercentage: 0.78,
          categoryPercentage: 0.84,
        },
      ],
    },
    options: {
      indexAxis: "y",
      maintainAspectRatio: false,
      layout: { padding: { right: 28 } },
      plugins: {
        legend: { display: false }, // a single series is named by the heading
        tooltip: {
          displayColors: false,
          callbacks: {
            label: (item) => `${item.parsed.x} upcoming launches`,
          },
        },
      },
      scales: {
        x: {
          beginAtZero: true,
          border: { display: false },
          grid: { color: grid, drawTicks: false },
          ticks: { color: muted, precision: 0, padding: 6 },
        },
        y: {
          border: { color: grid },
          grid: { display: false },
          ticks: { color: ink, padding: 6 },
        },
      },
    },
    plugins: [valueLabels],
  });
})();
