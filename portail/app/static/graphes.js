/* Graphiques du portail SkyPulse, en SVG / HTML sans bibliothèque.
   Règles : traits fins (2 px), grille et axes discrets, un seul axe Y, bulle au survol,
   couleurs lues dans les variables CSS (clair / sombre), vue tableau disponible pour chaque graphe. */
(function () {
  "use strict";
  const NS = "http://www.w3.org/2000/svg";
  const bulle = () => document.getElementById("bulle");
  const css = (nom) => getComputedStyle(document.documentElement).getPropertyValue(nom).trim();
  const echapper = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

  // Rampe séquentielle bleue (étapes 100 -> 700) ; en sombre, la valeur faible se fond dans la surface.
  const RAMPE = ["#cce3fd", "#b6d5f8", "#9dc8f7", "#84b9f3", "#6aabf1", "#519ced", "#338ced", "#257de0", "#2370cd", "#1b64be", "#1757ac", "#0f4a96", "#0e3d7e"];
  function couleurSequentielle(t) {
    const r = document.documentElement.dataset.theme === "dark" ? [...RAMPE].reverse() : RAMPE;
    const i = Math.max(0, Math.min(r.length - 1, Math.round(t * (r.length - 1))));
    return r[i];
  }
  function degrade() {
    const r = document.documentElement.dataset.theme === "dark" ? [...RAMPE].reverse() : RAMPE;
    return `linear-gradient(90deg, ${r.join(",")})`;
  }

  function montrerBulle(html, x, y) {
    const b = bulle();
    b.innerHTML = html;
    b.classList.add("visible");
    const w = b.offsetWidth, h = b.offsetHeight;
    let gx = x + 14, gy = y + 14;
    if (gx + w > innerWidth - 8) gx = x - w - 14;
    if (gy + h > innerHeight - 8) gy = y - h - 14;
    b.style.left = gx + "px";
    b.style.top = gy + "px";
  }
  function cacherBulle() { bulle().classList.remove("visible"); }

  // Animation d'entrée jouée une seule fois par conteneur : pas de nouvelle animation à chaque actualisation
  const dejaAnimes = new WeakSet();
  const mouvementReduit = () => matchMedia("(prefers-reduced-motion: reduce)").matches;
  function premiereFois(conteneur) {
    if (dejaAnimes.has(conteneur) || mouvementReduit()) return false;
    dejaAnimes.add(conteneur);
    return true;
  }
  let compteurId = 0;

  // Tracé lissé « monotone » (Fritsch-Carlson) : la courbe passe par chaque point sans dépasser les valeurs réelles
  function cheminMonotone(p) {
    if (p.length < 3) return p.map((q, i) => `${i ? "L" : "M"}${q[0].toFixed(1)},${q[1].toFixed(1)}`).join("");
    const n = p.length, d = [], m = new Array(n);
    for (let i = 0; i < n - 1; i++) d.push((p[i + 1][1] - p[i][1]) / ((p[i + 1][0] - p[i][0]) || 1e-9));
    m[0] = d[0]; m[n - 1] = d[n - 2];
    for (let i = 1; i < n - 1; i++) m[i] = d[i - 1] * d[i] <= 0 ? 0 : (d[i - 1] + d[i]) / 2;
    for (let i = 0; i < n - 1; i++) {
      if (d[i] === 0) { m[i] = 0; m[i + 1] = 0; continue; }
      const a = m[i] / d[i], b = m[i + 1] / d[i], s = a * a + b * b;
      if (s > 9) { const t = 3 / Math.sqrt(s); m[i] = t * a * d[i]; m[i + 1] = t * b * d[i]; }
    }
    let c = `M${p[0][0].toFixed(1)},${p[0][1].toFixed(1)}`;
    for (let i = 0; i < n - 1; i++) {
      const h = (p[i + 1][0] - p[i][0]) / 3;
      c += `C${(p[i][0] + h).toFixed(1)},${(p[i][1] + m[i] * h).toFixed(1)} ${(p[i + 1][0] - h).toFixed(1)},${(p[i + 1][1] - m[i + 1] * h).toFixed(1)} ${p[i + 1][0].toFixed(1)},${p[i + 1][1].toFixed(1)}`;
    }
    return c;
  }

  function el(nom, attrs, parent) {
    const n = document.createElementNS(NS, nom);
    for (const k in attrs) n.setAttribute(k, attrs[k]);
    if (parent) parent.appendChild(n);
    return n;
  }

  // Graduations « rondes » entre min et max
  function graduations(min, max, n = 5) {
    if (min === max) { max = min + 1; }
    const brut = (max - min) / n;
    const p = Math.pow(10, Math.floor(Math.log10(brut)));
    const pas = [1, 2, 2.5, 5, 10].map((m) => m * p).find((s) => s >= brut) || brut;
    const debut = Math.floor(min / pas) * pas, fin = Math.ceil(max / pas) * pas;
    const t = [];
    for (let v = debut; v <= fin + pas / 2; v += pas) t.push(+v.toFixed(10));
    return t;
  }

  /* Courbes. opts : series [{nom, couleur, points:[{x,y}]}], formatY, formatX, formatBulleX,
     typeX "date" | "nombre", hauteur, zeroY (axe Y depuis 0), etiquettesX [{x, texte}] */
  function courbes(conteneur, opts) {
    const dessiner = () => {
      conteneur.innerHTML = "";
      const series = opts.series.filter((s) => s.points.length);
      if (!series.length) { conteneur.innerHTML = '<div class="vide">Aucune donnée sur la période.</div>'; return; }
      if (series.length >= 2) {
        const leg = document.createElement("div");
        leg.className = "legende";
        leg.innerHTML = series.map((s) => `<span><i style="background:${s.couleur}"></i>${echapper(s.nom)}</span>`).join("");
        conteneur.appendChild(leg);
      }
      const cadre = document.createElement("div");
      cadre.className = "graphe";
      conteneur.appendChild(cadre);
      const L = Math.max(320, cadre.clientWidth || conteneur.clientWidth || 600);
      const H = opts.hauteur || 260;
      const m = { h: 12, d: series.length <= 4 && opts.etiquetteFin !== false ? 58 : 16, b: 28, g: 48 };
      const tous = series.flatMap((s) => s.points);
      const xs = tous.map((p) => +p.x), ys = tous.map((p) => p.y).filter((v) => v != null);
      const xmin = Math.min(...xs), xmax = Math.max(...xs);
      let ymin = Math.min(...ys), ymax = Math.max(...ys);
      if (opts.zeroY !== false) ymin = Math.min(0, ymin);
      const ty = graduations(ymin, ymax, 4);
      ymin = ty[0]; ymax = ty[ty.length - 1];
      const X = (v) => m.g + ((+v - xmin) / (xmax - xmin || 1)) * (L - m.g - m.d);
      const Y = (v) => H - m.b - ((v - ymin) / (ymax - ymin || 1)) * (H - m.h - m.b);
      const svg = el("svg", { viewBox: `0 0 ${L} ${H}`, height: H, role: "img", "aria-label": opts.titre || "graphique" }, cadre);
      ty.forEach((v) => {
        el("line", { x1: m.g, x2: L - m.d, y1: Y(v), y2: Y(v), class: v === ymin ? "axe-l" : "grille-l" }, svg);
        const t = el("text", { x: m.g - 8, y: Y(v) + 4, "text-anchor": "end" }, svg);
        t.textContent = opts.formatY ? opts.formatY(v) : v;
      });
      // Graduations X
      let tx = opts.etiquettesX;
      if (!tx) {
        const n = Math.max(2, Math.floor((L - m.g - m.d) / 110));
        tx = Array.from({ length: n + 1 }, (_, i) => {
          const v = xmin + ((xmax - xmin) * i) / n;
          return { x: v, texte: opts.formatX ? opts.formatX(v) : Math.round(v) };
        });
      }
      tx.forEach((g) => {
        const t = el("text", { x: X(g.x), y: H - 8, "text-anchor": "middle" }, svg);
        t.textContent = g.texte;
      });
      const animer = premiereFois(conteneur);
      const defs = el("defs", {}, svg);
      series.forEach((s) => {
        const pts = s.points.filter((p) => p.y != null).sort((a, b) => +a.x - +b.x);
        if (!pts.length) return;
        const coords = pts.map((p) => [X(p.x), Y(p.y)]);
        const d = opts.lisse === false ? coords.map((q, i) => `${i ? "L" : "M"}${q[0].toFixed(1)},${q[1].toFixed(1)}`).join("") : cheminMonotone(coords);
        if (opts.aire && series.length === 1) {
          // Aire en dégradé vertical : couleur de la série en haut, transparente sur l'axe
          const id = `degrade-${++compteurId}`;
          const lg = el("linearGradient", { id, x1: 0, x2: 0, y1: 0, y2: 1 }, defs);
          el("stop", { offset: "0%", "stop-color": s.couleur, "stop-opacity": 0.26 }, lg);
          el("stop", { offset: "100%", "stop-color": s.couleur, "stop-opacity": 0 }, lg);
          el("path", { d: `${d}L${coords[coords.length - 1][0].toFixed(1)},${Y(ymin)}L${coords[0][0].toFixed(1)},${Y(ymin)}Z`, class: `aire${animer ? " apparait" : ""}`, fill: `url(#${id})` }, svg);
        }
        const ligne = el("path", { d, class: "ligne", stroke: s.couleur }, svg);
        if (animer) {
          const longueur = Math.ceil(ligne.getTotalLength ? ligne.getTotalLength() : 0);
          if (longueur) {
            ligne.style.setProperty("--longueur", longueur);
            ligne.style.strokeDasharray = longueur;
            ligne.classList.add("trace");
            ligne.addEventListener("animationend", () => { ligne.style.strokeDasharray = ""; ligne.classList.remove("trace"); }, { once: true });
          }
        }
        if (series.length <= 4 && opts.etiquetteFin !== false) {
          const der = pts[pts.length - 1];
          const t = el("text", { x: X(der.x) + 8, y: Y(der.y) + 4, class: "etiq-fin" }, svg);
          t.textContent = series.length >= 2 ? s.nom : (opts.formatY ? opts.formatY(der.y) : der.y);
        }
      });
      // Survol : viseur vertical + bulle qui liste chaque série
      const viseur = el("line", { y1: m.h, y2: H - m.b, class: "viseur", visibility: "hidden" }, svg);
      const halos = series.map((s) => el("circle", { r: 10, fill: s.couleur, class: "halo", visibility: "hidden" }, svg));
      const points = series.map((s) => el("circle", { r: 4.5, fill: s.couleur, class: "point", visibility: "hidden" }, svg));
      const zone = el("rect", { x: m.g, y: 0, width: L - m.g - m.d, height: H - m.b, fill: "transparent" }, svg);
      const xsUniques = [...new Set(xs)].sort((a, b) => a - b);
      zone.addEventListener("mousemove", (e) => {
        const r = svg.getBoundingClientRect();
        const px = ((e.clientX - r.left) / r.width) * L;
        const vx = xmin + ((px - m.g) / (L - m.g - m.d)) * (xmax - xmin);
        let proche = xsUniques[0];
        for (const v of xsUniques) if (Math.abs(v - vx) < Math.abs(proche - vx)) proche = v;
        viseur.setAttribute("x1", X(proche)); viseur.setAttribute("x2", X(proche));
        viseur.setAttribute("visibility", "visible");
        let lignes = "";
        series.forEach((s, i) => {
          const p = s.points.find((q) => +q.x === proche);
          if (p && p.y != null) {
            for (const c of [points[i], halos[i]]) {
              c.setAttribute("cx", X(p.x)); c.setAttribute("cy", Y(p.y));
              c.setAttribute("visibility", "visible");
            }
            lignes += `<div class="l"><span><i style="background:${s.couleur}"></i>${echapper(s.nom)}</span><b>${opts.formatBulleY ? opts.formatBulleY(p.y, p) : opts.formatY(p.y)}</b></div>`;
          } else { points[i].setAttribute("visibility", "hidden"); halos[i].setAttribute("visibility", "hidden"); }
        });
        const titre = opts.formatBulleX ? opts.formatBulleX(proche) : (opts.formatX ? opts.formatX(proche) : proche);
        montrerBulle(`<div class="t">${echapper(titre)}</div>${lignes}`, e.clientX, e.clientY);
      });
      zone.addEventListener("mouseleave", () => {
        viseur.setAttribute("visibility", "hidden");
        points.concat(halos).forEach((p) => p.setAttribute("visibility", "hidden"));
        cacherBulle();
      });
    };
    dessiner();
    surRedimension(conteneur, dessiner);
  }

  /* Barres horizontales classées. elements [{nom, sous, valeur, texte, bulle, attenue, choisi, classe}] */
  function barres(conteneur, elements, opts = {}) {
    if (!elements.length) { conteneur.innerHTML = '<div class="vide">Aucune donnée sur la période.</div>'; return; }
    const max = opts.max ?? Math.max(...elements.map((e) => e.valeur || 0));
    const div = document.createElement("div");
    div.className = premiereFois(conteneur) ? "barres anime" : "barres";
    div.innerHTML = elements.map((e, i) => `
      <div class="barre${e.attenue ? " attenue" : ""}${e.choisi ? " choisie" : ""}${e.classe ? " " + echapper(e.classe) : ""}" data-i="${i}">
        <div class="nom" title="${echapper(e.nom)}">${echapper(e.nom)}${e.sous ? `<small>${echapper(e.sous)}</small>` : ""}</div>
        <div class="piste"><div class="rempli" style="width:${max ? Math.max(0.5, (100 * (e.valeur || 0)) / max) : 0}%"></div></div>
        <div class="val">${echapper(e.texte)}</div>
      </div>`).join("");
    div.addEventListener("mousemove", (ev) => {
      const b = ev.target.closest(".barre");
      if (!b) return cacherBulle();
      const e = elements[+b.dataset.i];
      montrerBulle(e.bulle || `<div class="t">${echapper(e.nom)}</div><div class="l"><span>Valeur</span><b>${echapper(e.texte)}</b></div>`, ev.clientX, ev.clientY);
    });
    div.addEventListener("mouseleave", cacherBulle);
    conteneur.innerHTML = "";
    conteneur.appendChild(div);
  }

  /* Carte thermique jour x heure. cellules [{jour 1..7, heure 0..23, valeur, vols}] */
  function thermique(conteneur, cellules, opts) {
    if (!cellules.length) { conteneur.innerHTML = '<div class="vide">Aucune donnée sur la période.</div>'; return; }
    const JOURS = ["Lun", "Mar", "Mer", "Jeu", "Ven", "Sam", "Dim"];
    const valides = cellules.filter((c) => c.valeur != null && c.vols >= (opts.volsMin || 0));
    const vmin = Math.min(...valides.map((c) => c.valeur)), vmax = Math.max(...valides.map((c) => c.valeur));
    const index = new Map(cellules.map((c) => [`${c.jour}-${c.heure}`, c]));
    let html = '<div class="carte-thermique"><div></div>';
    for (let h = 0; h < 24; h++) html += `<div class="tete">${h % 3 === 0 ? h + "h" : ""}</div>`;
    for (let j = 1; j <= 7; j++) {
      html += `<div class="tete" style="text-align:left">${JOURS[j - 1]}</div>`;
      for (let h = 0; h < 24; h++) {
        const c = index.get(`${j}-${h}`);
        const ok = c && c.valeur != null && c.vols >= (opts.volsMin || 0);
        const fond = ok ? couleurSequentielle((c.valeur - vmin) / (vmax - vmin || 1)) : "var(--surface-2)";
        html += `<div class="cellule" data-k="${j}-${h}" style="background:${fond}"></div>`;
      }
    }
    html += "</div>";
    html += `<div class="echelle"><span>${opts.format(vmin)}</span><div class="degrade" style="background:${degrade()}"></div><span>${opts.format(vmax)}</span><span>· gris : moins de ${opts.volsMin} vols</span></div>`;
    conteneur.innerHTML = html;
    conteneur.querySelector(".carte-thermique").addEventListener("mousemove", (ev) => {
      const k = ev.target.dataset && ev.target.dataset.k;
      if (!k) return cacherBulle();
      const c = index.get(k);
      const [j, h] = k.split("-").map(Number);
      montrerBulle(`<div class="t">${JOURS[j - 1]} · départ ${h}h-${h + 1}h</div>` +
        (c ? `<div class="l"><span>Taux de retard</span><b>${opts.format(c.valeur)}</b></div><div class="l"><span>Vols</span><b>${opts.nombre(c.vols)}</b></div>`
           : '<div class="l"><span>Aucun vol</span></div>'), ev.clientX, ev.clientY);
    });
    conteneur.querySelector(".carte-thermique").addEventListener("mouseleave", cacherBulle);
  }

  /* Tableau simple. colonnes [{titre, cle, nb, rendu}] */
  function tableau(conteneur, colonnes, lignes, opts = {}) {
    const corps = lignes.map((l) => `<tr${opts.miseEnAvant && opts.miseEnAvant(l) ? ' class="mis-en-avant"' : ""}>` +
      colonnes.map((c) => `<td${c.nb ? ' class="nb"' : ""}>${c.rendu ? c.rendu(l) : echapper(l[c.cle])}</td>`).join("") + "</tr>").join("");
    conteneur.innerHTML = `<div class="tableau-cadre"><table><thead><tr>${colonnes.map((c) => `<th${c.nb ? ' class="nb"' : ""}>${echapper(c.titre)}</th>`).join("")}</tr></thead><tbody>${corps}</tbody></table></div>`;
  }

  /* Bascule graphe <-> tableau sur une carte (accessibilité : les valeurs sont toujours lisibles) */
  // Rappelable à chaque actualisation : le choix graphique / tableau est gardé sur le bouton, un seul gestionnaire
  function bascule(bouton, zone, dessinerGraphe, dessinerTableau) {
    if (!bouton) { dessinerGraphe(zone); return; }
    const rendre = () => {
      const enTableau = bouton.dataset.mode === "tableau";
      enTableau ? dessinerTableau(zone) : dessinerGraphe(zone);
      bouton.textContent = enTableau ? "Graphique" : "Tableau";
    };
    bouton.onclick = () => { bouton.dataset.mode = bouton.dataset.mode === "tableau" ? "graphe" : "tableau"; rendre(); };
    rendre();
  }

  const observes = new WeakMap();
  function surRedimension(conteneur, rappel) {
    if (observes.has(conteneur)) observes.get(conteneur).disconnect();
    let largeur = conteneur.clientWidth, minuterie;
    const o = new ResizeObserver(() => {
      if (Math.abs(conteneur.clientWidth - largeur) < 8) return;
      largeur = conteneur.clientWidth;
      clearTimeout(minuterie);
      minuterie = setTimeout(rappel, 120);
    });
    o.observe(conteneur);
    observes.set(conteneur, o);
  }

  window.Graphes = { courbes, barres, thermique, tableau, bascule, couleurSequentielle, montrerBulle, cacherBulle, echapper, css };
})();
