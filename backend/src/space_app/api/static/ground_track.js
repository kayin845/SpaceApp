// FR-19 ground track: the last 24 h as a solid line, the next 24 h dashed, and a
// marker at the current position. Colours come from the CSS tokens.
//
// A track that crosses the antimeridian (longitude jumping from +180 to -180) is
// split there, with an interpolated point on each edge; drawn as one line it would
// cut horizontally across the whole map at every crossing.
(function () {
  const data = JSON.parse(document.getElementById("track-data").textContent);
  const css = getComputedStyle(document.documentElement);
  const token = (name, fallback) => css.getPropertyValue(name).trim() || fallback;
  const series = token("--series-1", "#2a78d6");
  const muted = token("--muted", "#898781");
  const ink = token("--ink", "#0b0b0b");

  // [[lat, lon], ...] -> [[[lat, lon], ...], ...] split at the antimeridian
  function splitAtAntimeridian(points) {
    const segments = [];
    let current = [];
    for (let i = 0; i < points.length; i++) {
      const p = points[i];
      if (current.length) {
        const prev = current[current.length - 1];
        const dLon = p[1] - prev[1];
        if (Math.abs(dLon) > 180) {
          // unwrap the next longitude, then find the latitude at the edge
          const edge = prev[1] > 0 ? 180 : -180;
          const nextLon = p[1] + (prev[1] > 0 ? 360 : -360);
          const f = (edge - prev[1]) / (nextLon - prev[1]);
          const lat = prev[0] + f * (p[0] - prev[0]);
          current.push([lat, edge]);
          segments.push(current);
          current = [[lat, -edge]];
        }
      }
      current.push(p);
    }
    if (current.length > 1) segments.push(current);
    return segments;
  }

  const map = L.map("track-map", { worldCopyJump: false, minZoom: 1 }).setView([0, 0], 1);
  L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 10,
    noWrap: true,
    attribution: '&copy; <a href="https://openstreetmap.org/copyright">OpenStreetMap</a>',
  }).addTo(map);

  const bounds = [];
  function draw(points, style, label) {
    splitAtAntimeridian(points).forEach(function (segment) {
      L.polyline(segment, style).addTo(map).bindTooltip(label, { sticky: true });
      segment.forEach((p) => bounds.push(p));
    });
  }

  draw(data.past, { color: series, weight: 2.5, opacity: 0.9 }, "last 24 hours");
  draw(data.future, { color: series, weight: 2, opacity: 0.8, dashArray: "6 6" }, "next 24 hours");

  if (data.current) {
    L.circleMarker(data.current, {
      radius: 7, color: "#fff", weight: 2, fillColor: ink, fillOpacity: 1,
    })
      .addTo(map)
      .bindTooltip(
        "now · " + data.current[0].toFixed(2) + "°, " + data.current[1].toFixed(2) + "°",
        { permanent: false }
      );
    bounds.push(data.current);
  } else {
    // no current-minute row: mark where the track meets "now" without claiming it is live
    const last = data.past.length ? data.past[data.past.length - 1] : data.future[0];
    if (last) {
      L.circleMarker(last, { radius: 5, color: muted, weight: 2, fillOpacity: 0 })
        .addTo(map)
        .bindTooltip("position at the track's current minute");
    }
  }

  if (bounds.length) {
    map.fitBounds(L.latLngBounds(bounds), { padding: [16, 16], maxZoom: 5 });
  }
})();
