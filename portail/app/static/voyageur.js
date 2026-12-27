/* Espace voyageur SkyPulse : page publique, sans compte.
   Données : statistiques historiques BTS 2023-2024 (tables Gold), via /api/voyageur/*. Aucune donnée temps réel. */
(function () {
  "use strict";
  const G = window.Graphes, e = G.echapper;
  const $ = (id) => document.getElementById(id);
  const fr = new Intl.NumberFormat("fr-FR");
  const nombre = (v) => (v == null ? "—" : fr.format(Math.round(v)));
  const pct = (v, d = 0) => (v == null ? "—" : (v * 100).toLocaleString("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d }) + " %");
  const minutes = (v) => (v == null ? "—" : `${Math.round(v)} min`);
  const MOIS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre", "novembre", "décembre"];
  const maj = (s) => s.charAt(0).toUpperCase() + s.slice(1);
  const sansAccent = (s) => s.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase();
  const QUAND = { "Nuit": "la nuit", "Tôt le matin": "tôt le matin", "Matin": "le matin", "Début d'après-midi": "en début d'après-midi",
    "Fin d'après-midi": "en fin d'après-midi", "Soirée": "en soirée", "Fin de soirée": "en fin de soirée" };
  const EXEMPLES = [["JFK", "LAX"], ["ORD", "LGA"], ["ATL", "MCO"], ["SFO", "SEA"]];

  const aeroports = new Map();   // code -> { code, nom, ville, destinations: [codes, du plus fréquenté au moins fréquenté] }
  const champDepart = $("v-depart"), champArrivee = $("v-arrivee"), choixMois = $("v-mois");
  const zone = $("v-resultat"), message = $("v-message");

  async function api(url) {
    const r = await fetch(url, { headers: { Accept: "application/json" } });
    if (!r.ok) {
      let texte = `Erreur ${r.status}`;
      try { const d = (await r.json()).detail; if (typeof d === "string") texte = d; } catch (_) { /* réponse non JSON */ }
      throw new Error(texte);
    }
    return r.json();
  }

  const libelle = (code) => { const a = aeroports.get(code); return a ? `${code} — ${a.ville}` : code; };
  const ville = (code) => (aeroports.get(code)?.ville || code).replace(/,\s*[A-Z]{2}$/, "");

  // Texte saisi -> code IATA : « JFK », « JFK — New York, NY », ou une partie du nom de ville / d'aéroport
  function codeDepuis(valeur, permis) {
    const v = valeur.trim();
    if (!v) return null;
    const m = v.toUpperCase().match(/^([A-Z]{3})(?=$|\s|—|-)/);
    if (m && aeroports.has(m[1]) && (!permis || permis.includes(m[1]))) return m[1];
    const q = sansAccent(v);
    const candidats = (permis || [...aeroports.keys()]).filter((c) => {
      const a = aeroports.get(c);
      return a && sansAccent(`${a.ville} ${a.nom}`).includes(q);
    });
    if (!permis) candidats.sort((a, b) => aeroports.get(b).destinations.length - aeroports.get(a).destinations.length);
    return candidats[0] || null;
  }

  function options(codes) {
    return codes.map((c) => `<option value="${e(libelle(c))}">${e(aeroports.get(c)?.nom || "")}</option>`).join("");
  }
  const destinations = (origine) => aeroports.get(origine)?.destinations || [];
  function majArrivees() {
    const o = codeDepuis(champDepart.value);
    const liste = [...destinations(o)].sort((a, b) => (aeroports.get(a)?.ville || a).localeCompare(aeroports.get(b)?.ville || b, "fr"));
    $("v-liste-arrivee").innerHTML = options(liste);
    champArrivee.placeholder = o ? `${liste.length} destinations directes` : "Choisissez d'abord le départ";
    return o;
  }

  function signaler(texte) { message.textContent = texte; message.hidden = !texte; }

  // ---------------------------------------------------------------- chargement d'un trajet
  async function charger(origine, destination, mois) {
    signaler("");
    champDepart.value = libelle(origine);
    majArrivees();
    champArrivee.value = libelle(destination);
    choixMois.value = mois || "";
    history.replaceState(null, "", `#${origine}-${destination}${mois ? "-" + mois : ""}`);
    document.title = `SkyPulse — ${origine} → ${destination}`;
    zone.innerHTML = '<div class="v-squelettes"><div class="squelette"></div><div class="squelette"></div><div class="squelette"></div></div>';
    try {
      rendre(await api(`/api/voyageur/route?origine=${origine}&destination=${destination}${mois ? "&mois=" + mois : ""}`));
    } catch (err) {
      zone.innerHTML = `<div class="erreur"><b>Impossible d'afficher ce trajet.</b> ${e(err.message)}</div>`;
    }
  }

  function bulle(nom, l, portee) {
    return `<div class="t">${e(nom)}</div>` +
      `<div class="l"><span>Partis à l'heure</span><b>${pct(1 - l.taux)}</b></div>` +
      `<div class="l"><span>En retard (≥ 15 min)</span><b>${pct(l.taux)}</b></div>` +
      `<div class="l"><span>Retard moyen</span><b>${minutes(l.retard_moyen)}</b></div>` +
      `<div class="l"><span>Vols ${e(portee)}</span><b>${nombre(l.vols)}</b></div>`;
  }

  // Meilleur et pire éléments, parmi ceux qui ont assez de vols pour une moyenne fiable
  function extremes(liste, volsMin) {
    const fiables = liste.filter((l) => l.taux != null && l.vols >= volsMin);
    if (fiables.length < 2) return { meilleur: null, pire: null };
    const tries = [...fiables].sort((a, b) => a.taux - b.taux);
    return { meilleur: tries[0], pire: tries[tries.length - 1] };
  }

  function barres(conteneur, liste, nomDe, volsMin, portee, choisi) {
    const { meilleur, pire } = extremes(liste, volsMin);
    G.barres(conteneur, liste.filter((l) => l.taux != null).map((l) => ({
      nom: nomDe(l), sous: l.heures || "", valeur: l.taux, texte: pct(l.taux),
      attenue: l.vols < volsMin, choisi: choisi && choisi(l),
      classe: l === meilleur ? "meilleur" : l === pire ? "pire" : "",
      bulle: bulle(nomDe(l), l, portee),
    })), { max: Math.max(...liste.map((l) => l.taux || 0)) * 1.05 });
    return { meilleur, pire };
  }

  function rendre(r) {
    const o = r.origine.code, d = r.destination.code;
    const nomMois = r.mois ? MOIS[r.mois - 1] : null;
    const sansVolCeMois = r.mois && !(r.route_mois && r.route_mois.vols);
    const ref = r.mois && !sansVolCeMois ? r.route_mois : r.route;
    const periode = r.mois && !sansVolCeMois ? `en ${nomMois}` : "sur l'année";
    const ecart = ref.taux - r.national.taux;
    const comparaison = ecart <= -0.02 ? { classe: "ok", texte: "Plus ponctuel que la moyenne des vols américains" }
      : ecart >= 0.02 ? { classe: "attention", texte: "Moins ponctuel que la moyenne des vols américains" }
      : { classe: "neutre", texte: "Dans la moyenne des vols américains" };
    const totalTranches = r.tranches.reduce((s, t) => s + t.vols, 0);
    const totalCompagnies = r.compagnies.reduce((s, c) => s + c.vols, 0);
    const portee = r.mois ? `en ${nomMois}, toutes routes` : "toutes routes";

    zone.innerHTML = `
      <div class="v-trajet">
        <div class="aero"><b>${e(o)}</b><span>${e(r.origine.ville || "")}</span><small>${e(r.origine.nom || "")}</small></div>
        <svg class="fleche" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M5 12h14M13 6l6 6-6 6"/></svg>
        <div class="aero"><b>${e(d)}</b><span>${e(r.destination.ville || "")}</span><small>${e(r.destination.nom || "")}</small></div>
        <span class="pastille bleu">${nombre(r.route.vols)} vols observés en 2023-2024</span>
      </div>
      ${sansVolCeMois ? `<div class="v-avertissement">Aucun vol observé en ${e(nomMois)} sur ce trajet : les chiffres portent sur toute l'année.</div>` : ""}
      ${r.route.vols < 500 ? `<div class="v-avertissement">Peu de vols sur ce trajet : les moyennes sont à lire avec prudence.</div>` : ""}

      <div class="grille g-2-1 v-haut">
        <section class="carte v-verdict">
          <div class="v-grand">${pct(1 - ref.taux)}</div>
          <div>
            <h2>des vols ${e(o)} → ${e(d)} partent à l'heure ${e(periode)}</h2>
            <p class="sous">Moins de 15 minutes de retard au départ. Moyenne de tous les vols américains${r.mois ? ` en ${e(nomMois)}` : ""} : ${pct(1 - r.national.taux)}.</p>
            <span class="statut ${comparaison.classe}"><i></i>${comparaison.texte}</span>
            <div class="v-compare" role="img" aria-label="Partis à l'heure : ce trajet ${pct(1 - ref.taux)}, tous les vols américains ${pct(1 - r.national.taux)}">
              <div><span>Ce trajet</span><div class="piste"><i style="width:${(100 * (1 - ref.taux)).toFixed(1)}%"></i></div><b>${pct(1 - ref.taux)}</b></div>
              <div class="ref"><span>Tous les vols américains</span><div class="piste"><i style="width:${(100 * (1 - r.national.taux)).toFixed(1)}%"></i></div><b>${pct(1 - r.national.taux)}</b></div>
              <div class="ref"><span>Départs de ${e(o)}</span><div class="piste"><i style="width:${(100 * (1 - r.aeroport_depart.taux)).toFixed(1)}%"></i></div><b>${pct(1 - r.aeroport_depart.taux)}</b></div>
            </div>
          </div>
        </section>
        <section class="carte">
          <div class="carte-tete"><div><h2>Nos conseils</h2><div class="sous">Tirés des chiffres ci-dessous</div></div></div>
          <ul class="v-conseils" id="v-conseils"></ul>
        </section>
      </div>

      <div class="grille g-4">
        <div class="carte tuile compacte"><div class="etiquette">Retard moyen au départ</div><div class="valeur">${minutes(ref.retard_moyen)}</div><div class="note">ce trajet, ${e(periode)} (vol en avance compté 0)</div></div>
        <div class="carte tuile compacte"><div class="etiquette">Vols annulés</div><div class="valeur">${pct(ref.taux_annulation, 1)}</div><div class="note">ce trajet, ${e(periode)}</div></div>
        <div class="carte tuile compacte"><div class="etiquette">Aéroport de départ</div><div class="valeur">${pct(1 - r.aeroport_depart.taux)}<small>à l'heure</small></div><div class="note">tous les vols au départ de ${e(o)}</div></div>
        <div class="carte tuile compacte"><div class="etiquette">Aéroport d'arrivée</div><div class="valeur">${pct(1 - r.aeroport_arrivee.taux)}<small>à l'heure</small></div><div class="note">tous les vols au départ de ${e(d)}</div></div>
      </div>

      <div class="grille g-2">
        <section class="carte">
          <div class="carte-tete"><div><h2>Selon le mois</h2><div class="sous">Part des vols en retard sur <b>ce trajet</b>, 2023 et 2024 réunis. Plus la barre est courte, mieux c'est.</div></div></div>
          <div id="v-mois-barres"></div>
        </section>
        <section class="carte">
          <div class="carte-tete"><div><h2>Selon la compagnie</h2><div class="sous">Part des vols en retard, <b>${e(portee)}</b>. Vérifiez quelles compagnies desservent votre trajet.</div></div></div>
          <div id="v-compagnies"></div>
        </section>
        <section class="carte">
          <div class="carte-tete"><div><h2>Selon l'heure de départ</h2><div class="sous">Part des vols en retard, <b>${e(portee)}</b>. Les retards s'accumulent au fil de la journée.</div></div></div>
          <div id="v-heures"></div>
        </section>
        <section class="carte">
          <div class="carte-tete"><div><h2>Selon le jour</h2><div class="sous">Part des vols en retard, <b>${e(portee)}</b>.</div></div></div>
          <div id="v-jours"></div>
        </section>
      </div>
      <div class="v-legende"><span><i class="meilleur"></i>le plus ponctuel</span><span><i class="pire"></i>le moins ponctuel</span><span><i class="attenue"></i>trop peu de vols pour comparer</span></div>`;

    const parMois = Array.from({ length: 12 }, (_, i) => r.par_mois.find((m) => m.mois === i + 1)).filter(Boolean);
    const m = barres($("v-mois-barres"), parMois, (l) => maj(MOIS[l.mois - 1]), 20, "sur ce trajet", (l) => l.mois === r.mois);
    const h = barres($("v-heures"), r.tranches, (l) => l.nom, totalTranches * 0.02, portee);
    const j = barres($("v-jours"), r.jours, (l) => l.nom, 0, portee);
    const c = barres($("v-compagnies"), r.compagnies, (l) => l.nom || l.code, totalCompagnies * 0.01, portee);

    const conseils = [];
    if (m.meilleur) {
      conseils.push(r.mois && !sansVolCeMois && m.meilleur.mois !== r.mois
        ? `Sur ce trajet, <b>${e(MOIS[m.meilleur.mois - 1])}</b> est le mois le plus ponctuel (${pct(m.meilleur.taux)} de retards, contre ${pct(ref.taux)} en ${e(nomMois)}).`
        : `Sur ce trajet, <b>${e(MOIS[m.meilleur.mois - 1])}</b> est le mois le plus ponctuel (${pct(m.meilleur.taux)} de retards) et <b>${e(MOIS[m.pire.mois - 1])}</b> le moins ponctuel (${pct(m.pire.taux)}).`);
    }
    if (h.meilleur) conseils.push(`Partez plutôt <b>${e(QUAND[h.meilleur.nom] || h.meilleur.nom)}</b> (${e(h.meilleur.heures)}) : ${pct(h.meilleur.taux)} de retards, contre ${pct(h.pire.taux)} ${e(QUAND[h.pire.nom] || h.pire.nom)}.`);
    if (j.meilleur) conseils.push(`Le <b>${e(j.meilleur.nom.toLowerCase())}</b> est le jour le plus ponctuel (${pct(j.meilleur.taux)} de retards), le ${e(j.pire.nom.toLowerCase())} le moins ponctuel (${pct(j.pire.taux)}).`);
    if (c.meilleur) conseils.push(`<b>${e(c.meilleur.nom || c.meilleur.code)}</b> est la compagnie la plus ponctuelle sur l'ensemble des États-Unis (${pct(c.meilleur.taux)} de retards), si elle dessert votre trajet.`);
    $("v-conseils").innerHTML = conseils.map((t) => `<li>${t}</li>`).join("") ||
      "<li>Pas assez de vols pour dégager une tendance fiable.</li>";
  }

  // ---------------------------------------------------------------- formulaire
  champDepart.addEventListener("change", () => {
    const o = majArrivees();
    if (o) {
      champDepart.value = libelle(o);
      const d = codeDepuis(champArrivee.value);
      if (champArrivee.value && !destinations(o).includes(d)) champArrivee.value = "";
      signaler("");
    } else if (champDepart.value.trim()) {
      signaler("Aéroport de départ introuvable dans les données BTS.");
    }
  });
  champArrivee.addEventListener("change", () => {
    const d = codeDepuis(champArrivee.value, destinations(codeDepuis(champDepart.value)));
    if (d) champArrivee.value = libelle(d);
  });
  $("v-inverser").addEventListener("click", () => {
    const o = codeDepuis(champDepart.value), d = codeDepuis(champArrivee.value);
    champDepart.value = d ? libelle(d) : champArrivee.value;
    majArrivees();
    champArrivee.value = o ? libelle(o) : "";
  });
  $("v-form").addEventListener("submit", (ev) => {
    ev.preventDefault();
    const o = codeDepuis(champDepart.value);
    if (!o) { signaler("Choisissez un aéroport de départ dans la liste (ville ou code, ex. JFK)."); champDepart.focus(); return; }
    const toutes = codeDepuis(champArrivee.value);
    const d = codeDepuis(champArrivee.value, destinations(o));
    if (!d) {
      signaler(toutes ? `Pas de vol direct régulier ${o} → ${toutes} dans les données (moins de 100 vols en deux ans).`
        : "Choisissez un aéroport d'arrivée dans la liste.");
      champArrivee.focus();
      return;
    }
    charger(o, d, +choixMois.value || null).then(() => zone.focus({ preventScroll: true }));
  });

  // ---------------------------------------------------------------- thème
  const btnTheme = $("theme");
  const majTheme = () => {
    const sombre = document.documentElement.dataset.theme === "dark";
    btnTheme.setAttribute("aria-label", sombre ? "Passer au thème clair" : "Passer au thème sombre");
    btnTheme.title = sombre ? "Thème clair" : "Thème sombre";
  };
  btnTheme.addEventListener("click", () => {
    const t = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = t;
    try { localStorage.setItem("skypulse-theme", t); } catch (_) { /* stockage indisponible */ }
    majTheme();
  });
  majTheme();

  // ---------------------------------------------------------------- démarrage
  choixMois.insertAdjacentHTML("beforeend", MOIS.map((n, i) => `<option value="${i + 1}">${maj(n)}</option>`).join(""));
  (async () => {
    let d;
    try { d = await api("/api/voyageur/aeroports"); } catch (err) {
      zone.innerHTML = `<div class="erreur"><b>Données indisponibles.</b> ${e(err.message)}</div>`;
      return;
    }
    d.aeroports.forEach((a) => aeroports.set(a.code, a));
    const departs = d.aeroports.filter((a) => a.destinations.length).map((a) => a.code);
    $("v-liste-depart").innerHTML = options(departs);
    $("v-exemples").insertAdjacentHTML("beforeend", EXEMPLES.filter(([o, a]) => destinations(o).includes(a))
      .map(([o, a]) => `<button type="button" data-o="${o}" data-d="${a}">${e(ville(o))} → ${e(ville(a))}</button>`).join(""));
    $("v-exemples").addEventListener("click", (ev) => {
      const b = ev.target.closest("button[data-o]");
      if (b) charger(b.dataset.o, b.dataset.d, +choixMois.value || null);
    });
    // Lien partageable : /voyageur#JFK-LAX ou /voyageur#JFK-LAX-7
    const lien = location.hash.slice(1).toUpperCase().match(/^([A-Z]{3})-([A-Z]{3})(?:-(\d{1,2}))?$/);
    if (lien && destinations(lien[1]).includes(lien[2])) {
      const mois = +lien[3];
      charger(lien[1], lien[2], mois >= 1 && mois <= 12 ? mois : null);
    }
  })();
})();
