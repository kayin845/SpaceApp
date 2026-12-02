// FR-30: draw graph results (neighbours or a shortest path) with Cytoscape.js.
(function () {
  "use strict";

  const dataTag = document.getElementById("graph-data");
  const container = document.getElementById("graph-diagram");
  if (!dataTag || !container) return;

  const data = JSON.parse(dataTag.textContent);
  const listView = document.getElementById("graph-list-view");
  const diagramView = document.getElementById("graph-diagram-view");
  const buttons = document.querySelectorAll(".view-toggle button");

  const TYPE_COLOURS = {
    Agency: "#2a78d6",
    Rocket: "#d6702a",
    Launch: "#8a4fd1",
    Pad: "#2f9e62",
    Satellite: "#c23f6b",
    Constellation: "#b08a12",
    User: "#5c6b7a",
  };

  let cy = null;

  function css(name, fallback) {
    const value = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return value || fallback;
  }

  function layout() {
    if (data.layout === "path") {
      // Keep the API's traversal order: left to right.
      return {
        name: "preset",
        positions: (node) => ({ x: node.data("order") * 210, y: 0 }),
        fit: true,
        padding: 40,
      };
    }
    return {
      name: "concentric",
      concentric: (node) => (node.data("focus") ? 2 : 1),
      levelWidth: () => 1,
      minNodeSpacing: 18,
      fit: true,
      padding: 30,
    };
  }

  function draw() {
    const ink = css("--ink", "#0b0b0b");
    const muted = css("--muted", "#898781");
    cy = cytoscape({
      container,
      elements: {
        nodes: data.nodes.map((node) => ({ data: node })),
        edges: data.edges.map((edge, index) => ({ data: { id: `e${index}`, ...edge } })),
      },
      layout: layout(),
      wheelSensitivity: 0.2,
      style: [
        {
          selector: "node",
          style: {
            "background-color": (node) => TYPE_COLOURS[node.data("type")] || muted,
            label: "data(label)",
            color: ink,
            "font-size": 10,
            "text-valign": "bottom",
            "text-margin-y": 4,
            "text-wrap": "ellipsis",
            "text-max-width": 140,
            width: 18,
            height: 18,
          },
        },
        { selector: "node[?focus]", style: { width: 30, height: 30, "font-weight": "bold" } },
        { selector: "node[url]", style: { "border-width": 2, "border-color": ink } },
        {
          selector: "edge",
          style: {
            width: 1.5,
            "line-color": muted,
            "target-arrow-color": muted,
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            label: "data(label)",
            "font-size": 9,
            color: muted,
            "text-rotation": "autorotate",
            "text-background-color": css("--plane", "#f9f9f7"),
            "text-background-opacity": 1,
          },
        },
      ],
    });
    cy.on("tap", "node", (event) => {
      const url = event.target.data("url");
      if (url) window.location.assign(url);
    });
  }

  function show(view) {
    const diagram = view === "diagram";
    diagramView.hidden = !diagram;
    if (listView) listView.hidden = diagram;
    buttons.forEach((button) => button.setAttribute("aria-pressed", String(button.dataset.view === view)));
    if (diagram && !cy) draw(); // the container must be visible before layout
  }

  buttons.forEach((button) => button.addEventListener("click", () => show(button.dataset.view)));
  // ?view=diagram opens the diagram directly (shareable link)
  if (new URLSearchParams(window.location.search).get("view") === "diagram") show("diagram");
})();
