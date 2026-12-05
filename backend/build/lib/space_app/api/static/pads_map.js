// Draws the search centre, its radius and every pad returned, then fits the view
// to all of them. Reads the colours from the CSS tokens so dark mode matches.
(function () {
  const payload = JSON.parse(document.getElementById("pad-data").textContent);
  const css = getComputedStyle(document.documentElement);
  const series = css.getPropertyValue("--series-1").trim() || "#2a78d6";
  const muted = css.getPropertyValue("--muted").trim() || "#898781";

  const centre = [payload.centre.lat, payload.centre.lon];
  // the view must exist before any layer is added, or Leaflet refuses the layer
  const map = L.map("map").setView(centre, 8);
  L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 18,
    attribution: '&copy; <a href="https://openstreetmap.org/copyright">OpenStreetMap</a>',
  }).addTo(map);

  const bounds = [];

  const circle = L.circle(centre, {
    radius: payload.centre.radius_km * 1000,
    color: muted,
    weight: 1,
    fillColor: series,
    fillOpacity: 0.05,
  }).addTo(map);
  bounds.push(circle.getBounds().getNorthEast(), circle.getBounds().getSouthWest());

  L.circleMarker(centre, {
    radius: 5, color: muted, weight: 2, fillColor: muted, fillOpacity: 1,
  })
    .addTo(map)
    .bindTooltip("search centre");

  payload.pads.forEach(function (pad) {
    if (!pad.location) return;
    const [lon, lat] = pad.location.coordinates;
    bounds.push([lat, lon]);
    // 8px marker with a 2px surface ring, so overlapping pads stay readable
    L.circleMarker([lat, lon], {
      radius: 8, color: "#fff", weight: 2, fillColor: series, fillOpacity: 1,
    })
      .addTo(map)
      .bindPopup(
        "<strong>" + pad.name + "</strong><br>" +
        (pad.location_name || "") + "<br>" +
        pad.distance_km + " km away · " + pad.past_launches + " past launches"
      );
  });

  if (bounds.length) {
    map.fitBounds(L.latLngBounds(bounds).pad(0.1));
  } else {
    map.setView(centre, 4);
  }
})();
