/* Portail SkyPulse — application monopage (routes #/vue, #/retards, #/predictions, #/modele, #/temps-reel, #/plateforme). */
(function () {
  "use strict";
  const G = window.Graphes;
  const e = G.echapper;
  const page = document.getElementById("page");
  const fr = new Intl.NumberFormat("fr-FR");
  const MOIS = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."];
  const MOIS_LONG = ["Janvier", "Février", "Mars", "Avril", "Mai", "Juin", "Juillet", "Août", "Septembre", "Octobre", "Novembre", "Décembre"];

  // ---------- formats
  const nombre = (v) => (v == null ? "—" : fr.format(Math.round(v)));
  const pct = (v, d = 1) => (v == null ? "—" : (v * 100).toLocaleString("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d }) + " %");
  const dec = (v, d = 1) => (v == null ? "—" : Number(v).toLocaleString("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d }));
  const compact = (v) => {
    if (v == null) return "—";
    if (v >= 1e6) return dec(v / 1e6, 1) + " M";
    if (v >= 1e4) return dec(v / 1e3, 0) + " k";
    return nombre(v);
  };
  const dateFr = (s, opts = { day: "numeric", month: "short", year: "numeric" }) => (s ? new Date(s).toLocaleDateString("fr-FR", opts) : "—");
  const heureFr = (s) => (s ? new Date(s).toLocaleString("fr-FR", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" }) : "—");
  const duree = (s) => {
    if (s == null) return "—";
    if (s < 90) return `${Math.round(s)} s`;
    if (s < 5400) return `${Math.round(s / 60)} min`;
    return `${dec(s / 3600, 1)} h`;
  };
  const couleur = (n) => G.css(n);
  const mouvementReduit = () => matchMedia("(prefers-reduced-motion: reduce)").matches;

  // ---------- chiffres animés : chaque tuile compte de sa valeur précédente vers la nouvelle (0 au premier affichage).
  // Le texte formaté (« 1,2 M », « 18,3 % », « 7 026 ») est relu, animé, puis réécrit à l'identique.
  const memoireTuiles = new Map();
  const NOMBRE_TEXTE = /^(-?\d[\d\u202f\u00a0 ]*(?:,\d+)?)(.*)$/s;
  function animerValeur(n) {
    if (n.dataset.anime) return;
    n.dataset.anime = "1";
    const t = n.firstChild;
    if (!t || t.nodeType !== 3) return;
    const m = t.nodeValue.trim().match(NOMBRE_TEXTE);
    if (!m) return;
    const cible = parseFloat(m[1].replace(/[\u202f\u00a0 ]/g, "").replace(",", "."));
    if (!isFinite(cible)) return;
    const decimales = (m[1].split(",")[1] || "").length;
    const cle = `${location.hash}|${n.closest(".tuile")?.querySelector(".etiquette")?.textContent || ""}`;
    const depart = memoireTuiles.has(cle) ? memoireTuiles.get(cle) : 0;
    memoireTuiles.set(cle, cible);
    if (depart === cible || mouvementReduit()) return;
    const fin = t.nodeValue, suffixe = m[2];
    const ecrire = (v) => v.toLocaleString("fr-FR", { minimumFractionDigits: decimales, maximumFractionDigits: decimales }) + suffixe;
    const t0 = performance.now(), D = depart === 0 ? 900 : 650;
    const pas = (now) => {
      const k = Math.min(1, (now - t0) / D);
      t.nodeValue = k < 1 ? ecrire(depart + (cible - depart) * (1 - Math.pow(1 - k, 3))) : fin;
      if (k < 1) requestAnimationFrame(pas);
    };
    requestAnimationFrame(pas);
  }
  new MutationObserver(() => page.querySelectorAll(".tuile .valeur:not([data-anime])").forEach(animerValeur))
    .observe(page, { childList: true, subtree: true });
  // Les outils (Airflow, MinIO...) n'écoutent que sur le Mac hôte : liens masqués pour les visiteurs du réseau
  const surCeMac = ["127.0.0.1", "localhost", "[::1]"].includes(location.hostname);
  // Profil « analyste » : ni page Modèle ni page Plateforme, et le serveur refuse aussi leurs API.
  let ANALYSTE = false;

  // ---------- connexion : jeton signé gardé en mémoire d'onglet (sessionStorage), envoyé en en-tête Authorization (pas de cookie)
  const CLE_JETON = "skypulse-jeton";
  const lireJeton = () => { try { return sessionStorage.getItem(CLE_JETON); } catch (_) { return null; } };
  function deconnecter() {
    try { sessionStorage.removeItem(CLE_JETON); } catch (_) { /* stockage indisponible */ }
    location.hash = "";
    location.reload();
  }

  const ICONES = {
    ok: '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="2"><circle cx="8" cy="8" r="6.5" stroke-width="1.5"/><path d="M5 8.2l2 2 4-4.2"/></svg>',
    attention: '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M8 1.8l6.5 11.7h-13z"/><path d="M8 6.2v3.4M8 11.6v.1" stroke-width="2"/></svg>',
    critique: '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="2"><circle cx="8" cy="8" r="6.5" stroke-width="1.5"/><path d="M5.6 5.6l4.8 4.8M10.4 5.6l-4.8 4.8"/></svg>',
    neutre: '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5"><circle cx="8" cy="8" r="6.5"/><path d="M5 8h6"/></svg>',
  };
  const statut = (niveau, texte) => `<span class="statut ${niveau}">${ICONES[niveau] || ICONES.neutre}${e(texte)}</span>`;
  const STATUT_SERVICE = { ok: ["ok", "En ligne"], erreur: ["attention", "Dégradé"], hors_ligne: ["critique", "Hors ligne"], inconnu: ["neutre", "Inconnu"] };

  async function api(chemin) {
    const jeton = lireJeton();
    const r = await fetch(chemin, { headers: jeton ? { Accept: "application/json", Authorization: `Bearer ${jeton}` } : { Accept: "application/json" } });
    if (r.status === 401) { deconnecter(); throw new Error("Session expirée, reconnexion…"); }
    if (!r.ok) {
      let msg = `${r.status}`;
      try { msg = (await r.json()).detail || msg; } catch (_) { /* corps non JSON */ }
      throw new Error(msg);
    }
    return r.json();
  }

  function entete(titre, sousTitre, actions = "") {
    return `<header class="entete"><div><h1>${e(titre)}</h1><p>${sousTitre}</p></div><div class="actions">${actions}</div></header>`;
  }
  function tuile(etiquette, valeur, note = "", unite = "", classe = "") {
    return `<div class="carte tuile ${classe}"><div class="etiquette">${etiquette}</div><div class="valeur">${valeur}${unite ? `<small>${unite}</small>` : ""}</div><div class="note">${note}</div></div>`;
  }
  function carte(id, titre, sous = "", avecTableau = false, contenu = "") {
    return `<section class="carte" id="${id}"><div class="carte-tete"><div><h2>${e(titre)}</h2>${sous ? `<div class="sous">${sous}</div>` : ""}</div>` +
      `<div class="outils">${avecTableau ? `<button class="btn petit" data-bascule="${id}">Tableau</button>` : ""}</div></div><div class="zone">${contenu || '<div class="squelette"></div>'}</div></section>`;
  }
  // Si l'utilisateur a changé de page pendant un chargement, on écrit dans un élément détaché (sans effet)
  const zone = (id) => document.querySelector(`#${id} .zone`) || document.createElement("div");
  const par = (id) => document.getElementById(id) || document.createElement("div");
  const bouton = (id) => document.querySelector(`[data-bascule="${id}"]`);
  const erreur = (err) => `<div class="erreur"><b>Données indisponibles.</b> ${e(err.message || err)}</div>`;

  let minuteries = [];
  function repeter(fn, ms) { minuteries.push(setInterval(fn, ms)); }

  // =====================================================================  VUE D'ENSEMBLE
  async function vue() {
    page.innerHTML = entete("Vue d'ensemble", ANALYSTE ? "Retards des vols intérieurs américains et flux temps réel" : "Retards des vols intérieurs américains, prédiction et état de la plateforme") +
      '<div class="grille g-4" id="tuiles"><div class="carte"><div class="squelette"></div></div></div>' +
      `<div class="grille g-2-1">${carte("c-serie", "Taux de retard au départ", "Part des vols partis avec 15 min de retard ou plus · moyenne mobile 7 jours", true)}` +
      `<div class="grille" style="margin:0">${ANALYSTE ? "" : carte("c-modele", "Modèle en production")}${carte("c-flux", "Flux temps réel OpenSky")}</div></div>` +
      `<div class="grille ${ANALYSTE ? "" : "g-2"}">${carte("c-annees", "Comparaison annuelle")}${ANALYSTE ? "" : carte("c-services", "Plateforme")}</div>`;

    api("/api/synthese").then((s) => {
      const [debut, fin] = [dateFr(s.debut, { month: "short", year: "numeric" }), dateFr(s.fin, { month: "short", year: "numeric" })];
      par("tuiles").innerHTML =
        tuile("Vols analysés", compact(s.vols), `${debut} → ${fin} · ${s.compagnies} compagnies, ${s.aeroports} aéroports`) +
        tuile("Taux de retard", pct(s.taux_retard), `${compact(s.vols_retard)} vols partis avec 15 min ou plus`) +
        tuile("Retard moyen au départ", dec(s.retard_moyen_min, 1), "par vol opéré, avances comprises", "min") +
        tuile("Taux d'annulation", pct(s.taux_annulation, 2), `${nombre(s.annulations)} vols annulés`);
      const points = s.serie.map((p) => ({ x: new Date(p.x).getTime(), y: p.taux7, brut: p.taux, vols: p.vols }));
      const ticks = [];
      for (const a of [2023, 2024]) for (const m of [0, 3, 6, 9]) ticks.push({ x: Date.UTC(a, m, 1), texte: `${MOIS[m]} ${String(a).slice(2)}` });
      G.bascule(bouton("c-serie"), zone("c-serie"),
        (z) => G.courbes(z, {
          titre: "Taux de retard, moyenne mobile 7 jours", aire: true, hauteur: 280,
          series: [{ nom: "Taux de retard (7 j)", couleur: couleur("--serie-1"), points }],
          formatY: (v) => pct(v, 0), formatBulleY: (v, p) => `${pct(v)} · jour : ${pct(p.brut)}`,
          formatBulleX: (x) => dateFr(x, { weekday: "short", day: "numeric", month: "long", year: "numeric" }),
          etiquettesX: ticks,
        }),
        (z) => G.tableau(z, [{ titre: "Mois", cle: "m" }, { titre: "Taux de retard", cle: "t", nb: true }, { titre: "Vols", cle: "v", nb: true }],
          agregerMois(s.serie)));
      zone("c-annees").innerHTML = `<div class="grille g-2" style="margin:0">${s.par_annee.map((a) => tuile(`Année ${a.annee}`, pct(a.taux), `${compact(a.vols)} vols`, "", "compacte")).join("")}</div>` +
        `<p class="texte-2" style="margin:12px 0 0">Journée la plus difficile : <b>${dateFr(s.pire_jour.jour, { weekday: "long", day: "numeric", month: "long", year: "numeric" })}</b>, ${pct(s.pire_jour.taux)} de vols en retard sur ${nombre(s.pire_jour.vols)}.</p>`;
    }).catch((err) => { par("tuiles").innerHTML = erreur(err); });

    if (!ANALYSTE) api("/api/modele").then((m) => {
      const v = m.courante;
      if (!v) { zone("c-modele").innerHTML = '<div class="vide">Aucun modèle enregistré.</div>'; return; }
      zone("c-modele").innerHTML = `<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px">
          <b>${e(m.nom)}</b><span class="pastille bleu">v${v.version} · @${e(m.alias)}</span></div>
        <div class="grille g-2" style="margin:0;gap:10px">
          ${tuile("AUC-ROC (test)", dec(v.metriques.test_auc_roc, 3), "", "", "compacte")}
          ${tuile("F1 (test)", dec(v.metriques.test_f1, 3), `seuil ${dec(v.metriques.test_seuil, 2)}`, "", "compacte")}
        </div><p style="margin:10px 0 0"><a href="#/modele">Détails du modèle →</a></p>`;
    }).catch((err) => { zone("c-modele").innerHTML = erreur(err); });

    const flux = () => api("/api/temps-reel?heures=1").then((t) => {
      const frais = t.age_tour_s != null && t.age_tour_s < 300;
      zone("c-flux").innerHTML = `<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px">
          ${frais ? statut("ok", "Flux actif") : statut("critique", "Flux interrompu")}<span class="texte-2">dernier relevé il y a ${duree(t.age_tour_s)}</span></div>
        <div class="grille g-2" style="margin:0;gap:10px">
          ${tuile("Avions suivis", nombre(t.avions), `dont ${nombre(t.en_vol)} en vol`, "", "compacte")}
          ${tuile("Latence de traitement", duree(t.latence_s), "Kafka → Silver", "", "compacte")}
        </div><p style="margin:10px 0 0"><a href="#/temps-reel">Voir le flux →</a></p>`;
    }).catch((err) => { zone("c-flux").innerHTML = erreur(err); });
    flux();
    repeter(flux, 30000);

    const services = () => api("/api/sante").then((s) => {
      const ok = s.services.filter((x) => x.statut === "ok").length;
      const n = s.services.length;
      zone("c-services").innerHTML = `<div style="margin-bottom:12px">${ok === n ? statut("ok", `${ok} services sur ${n} en ligne`) : statut("attention", `${ok} services sur ${n} en ligne`)}</div>` +
        `<div class="barres">${s.services.map((x) => `<div style="display:flex;justify-content:space-between;gap:10px"><span>${e(x.nom)}</span>${statut(...STATUT_SERVICE[x.statut])}</div>`).join("")}</div>` +
        `<p style="margin:12px 0 0"><a href="#/plateforme">État détaillé →</a></p>`;
    }).catch((err) => { zone("c-services").innerHTML = erreur(err); });
    if (!ANALYSTE) {
      services();
      repeter(services, 30000);
    }
  }

  function agregerMois(serie) {
    const m = new Map();
    serie.forEach((p) => {
      const d = new Date(p.x);
      const k = `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, "0")}`;
      const a = m.get(k) || { r: 0, v: 0 };
      a.r += (p.taux || 0) * p.vols; a.v += p.vols;
      m.set(k, a);
    });
    return [...m].map(([k, a]) => ({ m: `${MOIS_LONG[+k.slice(5) - 1]} ${k.slice(0, 4)}`, t: pct(a.r / a.v), v: nombre(a.v) }));
  }

  // =====================================================================  RETARDS
  const filtres = { annee: "", mois: "", compagnie: "" };
  let listeCompagnies = null;

  async function retards() {
    if (!listeCompagnies) listeCompagnies = await api("/api/compagnies").catch(() => []);
    const opt = (v, t, sel) => `<option value="${v}"${String(sel) === String(v) ? " selected" : ""}>${e(t)}</option>`;
    page.innerHTML = entete("Retards", "Indicateurs Gold calculés sur les vols BTS 2023-2024 (départ retardé de 15 min ou plus)",
      `<div class="filtres">
        <label>Année<select id="f-annee">${opt("", "Toutes", filtres.annee)}${opt(2023, "2023", filtres.annee)}${opt(2024, "2024", filtres.annee)}</select></label>
        <label>Mois<select id="f-mois">${opt("", "Tous", filtres.mois)}${MOIS_LONG.map((m, i) => opt(i + 1, m, filtres.mois)).join("")}</select></label>
        <label>Compagnie<select id="f-cie">${opt("", "Toutes", filtres.compagnie)}${listeCompagnies.map((c) => opt(c.code, `${c.nom} (${c.code})`, filtres.compagnie)).join("")}</select></label>
      </div>`) +
      `<div class="grille">${carte("c-tendance", "Évolution mensuelle du taux de retard", "", true)}</div>` +
      `<div class="grille g-2">${carte("c-cies", "Compagnies", "", true)}${carte("c-aero", "Aéroports de départ les plus touchés", "", true)}</div>` +
      `<div class="grille g-2">${carte("c-causes", "Causes des minutes de retard", "", true)}${carte("c-grille", "Taux de retard par jour et heure de départ", "", true)}</div>` +
      `<div class="grille">${carte("c-routes", "Routes les plus touchées")}</div>`;
    ["annee", "mois", "cie"].forEach((k) => document.getElementById(`f-${k}`).addEventListener("change", (ev) => {
      filtres[k === "cie" ? "compagnie" : k] = ev.target.value;
      retards();
    }));
    const q = new URLSearchParams(Object.entries(filtres).filter(([, v]) => v));
    let d;
    try { d = await api(`/api/retards?${q}`); } catch (err) { document.querySelectorAll(".zone").forEach((z) => (z.innerHTML = erreur(err))); return; }
    const periode = [filtres.mois ? MOIS_LONG[filtres.mois - 1] : "", filtres.annee || "2023-2024"].filter(Boolean).join(" ");
    const nomCie = filtres.compagnie ? (listeCompagnies.find((c) => c.code === filtres.compagnie) || {}).nom : "toutes compagnies";
    const sous = (id, t) => { document.querySelector(`#${id} .sous`)?.remove(); document.querySelector(`#${id} .carte-tete > div`).insertAdjacentHTML("beforeend", `<div class="sous">${t}</div>`); };

    // Tendance : 2023 et 2024 superposées (une couleur par année, même ordre partout)
    sous("c-tendance", `${e(nomCie)} · une courbe par année, de janvier à décembre`);
    const parAnnee = (a) => d.tendance.filter((t) => t.annee === a).map((t) => ({ x: t.mois, y: t.taux, vols: t.vols }));
    G.bascule(bouton("c-tendance"), zone("c-tendance"),
      (z) => G.courbes(z, {
        titre: "Taux de retard mensuel", hauteur: 250,
        series: [{ nom: "2023", couleur: couleur("--serie-1"), points: parAnnee(2023) }, { nom: "2024", couleur: couleur("--serie-2"), points: parAnnee(2024) }],
        formatY: (v) => pct(v, 0), formatBulleY: (v) => pct(v), formatBulleX: (x) => MOIS_LONG[x - 1],
        etiquettesX: MOIS.map((m, i) => ({ x: i + 1, texte: m })),
      }),
      (z) => G.tableau(z, [{ titre: "Mois", cle: "m" }, { titre: "Taux de retard", cle: "t", nb: true }, { titre: "Vols", cle: "v", nb: true }],
        d.tendance.map((t) => ({ m: `${MOIS_LONG[t.mois - 1]} ${t.annee}`, t: pct(t.taux), v: nombre(t.vols) }))));

    sous("c-cies", `${e(periode)} · classées par taux de retard`);
    G.bascule(bouton("c-cies"), zone("c-cies"),
      (z) => G.barres(z, d.compagnies.map((c) => ({
        nom: c.nom, sous: c.code, valeur: c.taux, texte: pct(c.taux),
        attenue: filtres.compagnie && c.code !== filtres.compagnie, choisi: c.code === filtres.compagnie,
        bulle: `<div class="t">${e(c.nom)} (${e(c.code)})</div><div class="l"><span>Taux de retard</span><b>${pct(c.taux)}</b></div><div class="l"><span>Retard moyen</span><b>${dec(c.retard_moyen)} min</b></div><div class="l"><span>Annulations</span><b>${pct(c.taux_annulation, 2)}</b></div><div class="l"><span>Vols</span><b>${nombre(c.vols)}</b></div>`,
      }))),
      (z) => G.tableau(z, [{ titre: "Compagnie", rendu: (c) => `${e(c.nom)} (${e(c.code)})` }, { titre: "Taux de retard", nb: true, rendu: (c) => pct(c.taux) },
        { titre: "Retard moyen", nb: true, rendu: (c) => `${dec(c.retard_moyen)} min` }, { titre: "Annulations", nb: true, rendu: (c) => pct(c.taux_annulation, 2) }, { titre: "Vols", nb: true, rendu: (c) => nombre(c.vols) }], d.compagnies,
        { miseEnAvant: (c) => c.code === filtres.compagnie }));

    sous("c-aero", `${e(periode)} · toutes compagnies · aéroports avec au moins ${filtres.mois ? "2 000" : "20 000"} départs`);
    G.bascule(bouton("c-aero"), zone("c-aero"),
      (z) => G.barres(z, d.aeroports.map((a) => ({
        nom: `${a.code} · ${a.ville || ""}`, valeur: a.taux, texte: pct(a.taux),
        bulle: `<div class="t">${e(a.nom || a.code)}</div><div class="l"><span>Taux de retard</span><b>${pct(a.taux)}</b></div><div class="l"><span>Retard moyen</span><b>${dec(a.retard_moyen)} min</b></div><div class="l"><span>Départs</span><b>${nombre(a.vols)}</b></div>`,
      }))),
      (z) => G.tableau(z, [{ titre: "Aéroport", rendu: (a) => `${e(a.code)} · ${e(a.nom || "")}` }, { titre: "Taux de retard", nb: true, rendu: (a) => pct(a.taux) },
        { titre: "Retard moyen", nb: true, rendu: (a) => `${dec(a.retard_moyen)} min` }, { titre: "Départs", nb: true, rendu: (a) => nombre(a.vols) }], d.aeroports));

    sous("c-causes", `${e(nomCie)} · ${e(periode)} · part des minutes de retard à l'arrivée, déclarées par les compagnies`);
    G.bascule(bouton("c-causes"), zone("c-causes"),
      (z) => G.barres(z, d.causes.map((c) => ({
        nom: c.nom, valeur: c.part, texte: pct(c.part),
        bulle: `<div class="t">${e(c.nom)}</div><div class="l"><span>Part des minutes</span><b>${pct(c.part)}</b></div><div class="l"><span>Minutes</span><b>${nombre(c.minutes)}</b></div>`,
      })), { max: 1 }),
      (z) => G.tableau(z, [{ titre: "Cause", cle: "nom" }, { titre: "Part", nb: true, rendu: (c) => pct(c.part) }, { titre: "Minutes", nb: true, rendu: (c) => nombre(c.minutes) }], d.causes));

    sous("c-grille", `${e(nomCie)} · ${e(periode)} · heure locale de départ prévue`);
    const cellules = d.grille.map((c) => ({ jour: c.jour, heure: c.heure, valeur: c.taux, vols: c.vols }));
    G.bascule(bouton("c-grille"), zone("c-grille"),
      (z) => G.thermique(z, cellules, { format: (v) => pct(v, 0), nombre, volsMin: filtres.compagnie || filtres.mois ? 30 : 300 }),
      (z) => G.tableau(z, [{ titre: "Jour", rendu: (c) => ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"][c.jour - 1] },
        { titre: "Heure", rendu: (c) => `${c.heure}h` }, { titre: "Taux de retard", nb: true, rendu: (c) => pct(c.valeur) }, { titre: "Vols", nb: true, rendu: (c) => nombre(c.vols) }], cellules));

    sous("c-routes", `${e(periode)} · toutes compagnies · routes avec au moins ${filtres.mois ? 150 : "1 500"} vols`);
    G.tableau(zone("c-routes"), [
      { titre: "Route", rendu: (r) => `<b>${e(r.origine)}</b> → <b>${e(r.destination)}</b>` },
      { titre: "Taux de retard", rendu: (r) => barreRisque(r.taux, 0.6) },
      { titre: "Retard moyen", nb: true, rendu: (r) => `${dec(r.retard_moyen)} min` },
      { titre: "Vols", nb: true, rendu: (r) => nombre(r.vols) }], d.routes);
  }

  function barreRisque(p, echelle = 1) {
    const l = Math.min(100, (100 * (p || 0)) / echelle);
    return `<div class="risque"><div class="piste"><div class="rempli" style="width:${l}%;background:var(--serie-1)"></div></div><span>${pct(p, 0)}</span></div>`;
  }

  // =====================================================================  VOLS À RISQUE
  const etatPred = { recherche: "", compagnie: "", origine: "", risque: false, page: 0, tri: "proba", sens: -1 };
  async function predictions() {
    page.innerHTML = entete("Vols à risque", '<span class="squelette" style="display:inline-block;width:280px"></span>') +
      `<div class="grille g-2-1"><div class="grille g-3" id="tuiles" style="margin:0"></div>${carte("c-matrice", "Prédictions face à la réalité", "Statut connu après coup (retard au départ ≥ 15 min)")}</div>` +
      `<div class="grille">${carte("c-vols", "Vols programmés dans l'heure suivante")}</div>`;
    let d;
    try { d = await api("/api/predictions"); } catch (err) { zone("c-vols").innerHTML = erreur(err); return; }
    if (!d.lot) { zone("c-vols").innerHTML = '<div class="vide">Aucune prédiction : lancez predict_upcoming_flights.py.</div>'; return; }
    const r = d.resume;
    page.querySelector(".entete p").innerHTML = `Lot du ${e(heureFr(d.lot))} UTC · modèle v${e(r.version)} · ${nombre(r.vols)} vols évalués (BTS rejoué : décembre 2024)`;
    par("tuiles").innerHTML =
      tuile("Vols évalués", nombre(r.vols), "départs de l'heure suivante", "", "compacte") +
      tuile("Retards prédits", nombre(r.retards_predits), `${pct(r.retards_predits / r.vols)} des vols`, "", "compacte") +
      tuile("Retards réels", nombre(r.retards_reels), `${pct(r.retards_reels / r.vols)} des vols`, "", "compacte") +
      tuile("Exactitude", pct(r.exactitude), "prédictions justes", "", "compacte") +
      tuile("Précision", pct(r.precision), "retards prédits confirmés", "", "compacte") +
      tuile("Rappel", pct(r.rappel), "retards réels détectés", "", "compacte");
    const mtx = r.matrice;
    zone("c-matrice").innerHTML = `<div class="matrice">
        <div></div><div class="ent col">Retard réel</div><div class="ent col">À l'heure</div>
        <div class="ent">Prédit en retard</div><div class="case juste"><b>${nombre(mtx.tp)}</b>vrais positifs</div><div class="case"><b>${nombre(mtx.fp)}</b>fausses alertes</div>
        <div class="ent">Prédit à l'heure</div><div class="case"><b>${nombre(mtx.fn)}</b>retards manqués</div><div class="case juste"><b>${nombre(mtx.tn)}</b>vrais négatifs</div>
      </div><p class="texte-2" style="margin:14px 0 0">Le seuil de décision privilégie la précision : une alerte est le plus souvent fondée, au prix de retards non détectés.</p>`;

    const cies = [...new Set(d.vols.map((v) => v.compagnie))].sort();
    const origines = [...new Set(d.vols.map((v) => v.origine))].sort();
    zone("c-vols").innerHTML = `<div class="filtres" style="margin-bottom:12px">
        <input type="search" id="p-rech" placeholder="Vol, avion, aéroport…" value="${e(etatPred.recherche)}" aria-label="Rechercher">
        <select id="p-cie" aria-label="Compagnie"><option value="">Toutes compagnies</option>${cies.map((c) => `<option${c === etatPred.compagnie ? " selected" : ""}>${e(c)}</option>`).join("")}</select>
        <select id="p-ori" aria-label="Aéroport de départ"><option value="">Tous départs</option>${origines.map((c) => `<option${c === etatPred.origine ? " selected" : ""}>${e(c)}</option>`).join("")}</select>
        <label style="flex-direction:row;align-items:center;gap:6px;font-size:13px;color:var(--encre)"><input type="checkbox" id="p-risque"${etatPred.risque ? " checked" : ""}> Seulement les retards prédits</label>
      </div><div id="p-table"></div>`;
    const rendre = () => tableVols(d.vols);
    const surChange = (k, v) => { etatPred[k] = v; etatPred.page = 0; rendre(); };
    document.getElementById("p-rech").addEventListener("input", (ev) => surChange("recherche", ev.target.value));
    document.getElementById("p-cie").addEventListener("change", (ev) => surChange("compagnie", ev.target.value));
    document.getElementById("p-ori").addEventListener("change", (ev) => surChange("origine", ev.target.value));
    document.getElementById("p-risque").addEventListener("change", (ev) => surChange("risque", ev.target.checked));
    rendre();
  }

  function tableVols(vols) {
    const q = etatPred.recherche.trim().toUpperCase();
    let l = vols.filter((v) => (!etatPred.compagnie || v.compagnie === etatPred.compagnie) && (!etatPred.origine || v.origine === etatPred.origine) &&
      (!etatPred.risque || v.prediction === 1) &&
      (!q || `${v.compagnie}${v.numero} ${v.compagnie} ${v.numero} ${v.avion} ${v.origine} ${v.destination}`.toUpperCase().includes(q)));
    const cle = { proba: (v) => v.proba, depart: (v) => v.depart, vol: (v) => `${v.compagnie}${String(v.numero).padStart(5, "0")}` }[etatPred.tri];
    l = [...l].sort((a, b) => (cle(a) > cle(b) ? 1 : cle(a) < cle(b) ? -1 : 0) * etatPred.sens);
    const parPage = 20, pages = Math.max(1, Math.ceil(l.length / parPage));
    etatPred.page = Math.min(etatPred.page, pages - 1);
    const morceau = l.slice(etatPred.page * parPage, (etatPred.page + 1) * parPage);
    const fleche = (k) => (etatPred.tri === k ? (etatPred.sens < 0 ? " ↓" : " ↑") : "");
    const cible = document.getElementById("p-table");
    cible.innerHTML = `<div class="tableau-cadre"><table><thead><tr>
        <th class="tri" data-tri="vol">Vol${fleche("vol")}</th><th class="tri" data-tri="depart">Départ prévu${fleche("depart")}</th><th>Route</th><th>Avion</th>
        <th class="tri" data-tri="proba">Risque de retard${fleche("proba")}</th><th>Prédiction</th><th>Réalité</th></tr></thead><tbody>
        ${morceau.map((v) => {
          const juste = v.reel == null ? null : v.prediction === v.reel;
          return `<tr><td><b>${e(v.compagnie)} ${e(v.numero)}</b></td>
            <td>${e(new Date(v.depart).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit", timeZone: "UTC" }))} <span class="texte-2">heure locale</span></td>
            <td>${e(v.origine)} → ${e(v.destination)}</td><td class="texte-2">${e(v.avion || "—")}</td>
            <td>${risqueVol(v.proba, v.prediction)}</td>
            <td>${v.prediction === 1 ? statut("attention", "Retard probable") : statut("neutre", "À l'heure")}</td>
            <td>${v.reel == null ? '<span class="texte-2">inconnue</span>' : `${v.reel === 1 ? "En retard" : "À l'heure"} ${juste ? statut("ok", "juste") : statut("critique", "erreur")}`}</td></tr>`;
        }).join("") || '<tr><td colspan="7" class="vide">Aucun vol ne correspond aux filtres.</td></tr>'}
      </tbody></table></div>
      <div class="pagination"><span>${nombre(l.length)} vols · page ${etatPred.page + 1} sur ${pages}</span>
        <div class="actions"><button class="btn petit" id="p-prec"${etatPred.page === 0 ? " disabled" : ""}>← Précédente</button><button class="btn petit" id="p-suiv"${etatPred.page >= pages - 1 ? " disabled" : ""}>Suivante →</button></div></div>`;
    cible.querySelectorAll("th.tri").forEach((th) => th.addEventListener("click", () => {
      const k = th.dataset.tri;
      etatPred.sens = etatPred.tri === k ? -etatPred.sens : (k === "proba" ? -1 : 1);
      etatPred.tri = k;
      tableVols(vols);
    }));
    cible.querySelector("#p-prec").addEventListener("click", () => { etatPred.page--; tableVols(vols); });
    cible.querySelector("#p-suiv").addEventListener("click", () => { etatPred.page++; tableVols(vols); });
  }
  function risqueVol(p, prediction) {
    // Rouge = au-dessus du seuil du modèle (retard prédit) ; jamais seule : la valeur et le libellé sont écrits
    const c = prediction === 1 ? "var(--critique)" : p >= 0.4 ? "var(--serieux)" : "var(--encre-3)";
    return `<div class="risque"><div class="piste"><div class="rempli" style="width:${Math.round(p * 100)}%;background:${c}"></div></div><span>${pct(p, 0)}</span></div>`;
  }

  // =====================================================================  MODÈLE
  async function modele() {
    page.innerHTML = entete("Modèle", "Prédiction du retard au départ (≥ 15 min), suivi dans MLflow") +
      '<div class="grille g-4" id="tuiles"></div>' +
      `<div class="grille g-2">${carte("c-metriques", "Performances", "Validation : sept.-oct. 2024 · test : nov.-déc. 2024 (jamais vus à l'entraînement)")}${carte("c-importance", "Features les plus importantes", "Gain moyen apporté par chaque variable (XGBoost)", true)}</div>` +
      `<div class="grille g-2">${carte("c-essais", "Recherche des réglages", "Choix sur la validation uniquement")}${carte("c-versions", "Historique des versions")}</div>` +
      `<div class="grille">${carte("c-derive", "Dérive des données", "Indice PSI entre les données d'entraînement et les vols récents · au-delà de 0,25 : changement notable")}</div>`;
    let m;
    try { m = await api("/api/modele"); } catch (err) { par("tuiles").innerHTML = erreur(err); return; }
    const v = m.courante;
    if (!v) { par("tuiles").innerHTML = '<div class="vide">Aucun modèle enregistré dans MLflow.</div>'; return; }
    const p = m.parametres, mt = v.metriques;
    par("tuiles").innerHTML =
      tuile("Version en production", `v${v.version}`, `${e(m.nom)} · alias @${e(m.alias)}`) +
      tuile("AUC-ROC (test)", dec(mt.test_auc_roc, 3), `validation ${dec(mt.val_auc_roc, 3)}`) +
      tuile("F1 (test)", dec(mt.test_f1, 3), `seuil de décision ${dec(mt.test_seuil, 2)}`) +
      tuile("Entraînement", compact(+p.vols_train), `vols · ${e(p.arbres)} arbres · ${duree(mt.duree_s)}`);
    const lignes = [["AUC-ROC", "auc_roc", 3], ["PR-AUC", "pr_auc", 3], ["Précision", "precision", 3], ["Rappel", "recall", 3], ["F1", "f1", 3], ["Seuil", "seuil", 2]];
    zone("c-metriques").innerHTML = `<div class="tableau-cadre"><table><thead><tr><th>Métrique</th><th class="nb">Validation</th><th class="nb">Test</th></tr></thead><tbody>
      ${lignes.map(([n, k, d]) => `<tr><td>${n}</td><td class="nb">${dec(mt["val_" + k], d)}</td><td class="nb"><b>${dec(mt["test_" + k], d)}</b></td></tr>`).join("")}
      </tbody></table></div>
      <dl class="cles" style="margin:16px 0 0"><dt>Algorithme</dt><dd>XGBoost (${e(p.tree_method)}, ${e(p.device)})</dd>
      <dt>Profondeur max.</dt><dd>${e(p.max_depth)}</dd><dt>min_child_weight</dt><dd>${e(p.min_child_weight)}</dd>
      <dt>Taux d'apprentissage</dt><dd>${e(p.learning_rate)}</dd><dt>Échantillonnage</dt><dd>lignes ${e(p.subsample)} · colonnes ${e(p.colsample_bytree)}</dd></dl>`;
    G.bascule(bouton("c-importance"), zone("c-importance"),
      (z) => G.barres(z, m.importance.map((f) => ({ nom: f.feature, valeur: f.valeur, texte: pct(f.valeur) }))),
      (z) => G.tableau(z, [{ titre: "Feature", cle: "feature" }, { titre: "Importance", nb: true, rendu: (f) => pct(f.valeur) }], m.importance));
    const meilleur = Math.max(...m.essais.map((x) => x.auc_val));
    G.tableau(zone("c-essais"), [
      { titre: "", rendu: (x) => (x.auc_val === meilleur ? '<span class="pastille bleu">retenu</span>' : "") },
      { titre: "Profondeur", nb: true, cle: "max_depth" }, { titre: "Poids min.", nb: true, cle: "min_child_weight" },
      { titre: "Arbres", nb: true, rendu: (x) => nombre(x.arbres) }, { titre: "AUC val.", nb: true, rendu: (x) => (x.auc_val === meilleur ? `<b>${dec(x.auc_val, 4)}</b>` : dec(x.auc_val, 4)) }],
      m.essais, { miseEnAvant: (x) => x.auc_val === meilleur });
    const alertes = m.derive.filter((x) => x.alerte).length;
    let tout = false;
    const rendreDerive = () => {
      const lignes = tout ? m.derive : m.derive.slice(0, 10);
      const colonnes = [
        { titre: "Variable", cle: "feature" }, { titre: "Type", rendu: (x) => `<span class="pastille">${x.type === "lente" ? "lente (30 j)" : "rapide"}</span>` },
        { titre: "PSI", rendu: (x) => `<div class="risque"><div class="piste"><div class="rempli" style="width:${Math.min(100, x.psi * 50)}%;background:var(--serie-1)"></div></div><span>${dec(x.psi, 2)}</span></div>` },
        { titre: "État", rendu: (x) => (x.alerte ? statut("critique", "Alerte") : x.type === "lente" && x.psi > 0.25 ? statut("neutre", "Attendu (lente)") : statut("ok", "Normal")) },
        { titre: "", rendu: (x) => `<button type="button" class="btn petit voir-detail${x.alerte ? " alerte" : ""}" data-feature="${e(x.feature)}" aria-haspopup="dialog">Voir détail<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M9 6l6 6-6 6"/></svg></button>` }];
      G.tableau(zone("c-derive"), colonnes, lignes);
      zone("c-derive").onclick = (ev) => {
        const b = ev.target.closest(".voir-detail");
        if (b) detailDerive(b.dataset.feature, m.importance, b);
      };
      zone("c-derive").insertAdjacentHTML("afterbegin", `<p style="margin:0 0 10px">${alertes ? statut("critique", `${alertes} variable(s) en alerte`) : statut("ok", "Aucune alerte")} <span class="texte-2">· ${m.derive.length} variables suivies, classées par PSI</span></p>`);
      zone("c-derive").insertAdjacentHTML("beforeend", `<div class="pagination"><span>Les variables lentes (taux sur 30 jours) suivent la saison : un PSI élevé y est attendu et ne déclenche pas d'alerte.</span>${m.derive.length > 10 ? `<button class="btn petit" id="d-tout">${tout ? "Réduire" : `Afficher les ${m.derive.length} variables`}</button>` : ""}</div>`);
      const b = document.getElementById("d-tout");
      if (b) b.addEventListener("click", () => { tout = !tout; rendreDerive(); });
    };
    rendreDerive();
    G.tableau(zone("c-versions"), [
      { titre: "Version", rendu: (x) => `<b>v${e(x.version)}</b>` }, { titre: "Alias", rendu: (x) => (x.alias ? `<span class="pastille bleu">@${e(x.alias)}</span>` : "—") },
      { titre: "Enregistrée le", rendu: (x) => e(heureFr(x.creation)) }, { titre: "Run", rendu: (x) => `<span class="texte-2">${e(x.run_nom)} · ${e(x.run_id.slice(0, 8))}</span>` },
      { titre: "AUC test", nb: true, rendu: (x) => dec(x.metriques.test_auc_roc, 4) }, { titre: "F1 test", nb: true, rendu: (x) => dec(x.metriques.test_f1, 4) }], m.versions,
      { miseEnAvant: (x) => x.version === v.version });
  }

  // ---------- « Voir détail » d'une variable du tableau de dérive : panneau latéral
  const NOMS_FEATURES = {
    carrier_delay_rate_3h: "Taux de retard de la compagnie sur les 3 h précédentes",
    origin_delay_rate_3h: "Taux de retard de l'aéroport de départ sur les 3 h précédentes",
    dest_delay_rate_3h: "Taux de retard de l'aéroport d'arrivée sur les 3 h précédentes",
    carrier_delay_rate_30d: "Taux de retard de la compagnie sur 30 jours",
    origin_delay_rate_30d: "Taux de retard de l'aéroport de départ sur 30 jours",
    dest_delay_rate_30d: "Taux de retard de l'aéroport d'arrivée sur 30 jours",
    origin_temperature_2m: "Température à l'aéroport de départ",
    dest_temperature_2m: "Température à l'aéroport d'arrivée",
  };
  function fermerTiroir() {
    const t = document.getElementById("tiroir");
    if (!t) return;
    const retour = t._retour;
    t.classList.add("sortie");
    setTimeout(() => t.remove(), mouvementReduit() ? 0 : 180);
    document.removeEventListener("keydown", t._clavier);
    retour?.focus?.();
  }
  async function detailDerive(feature, importance, declencheur) {
    fermerTiroir();
    const t = document.createElement("div");
    t.id = "tiroir";
    t.className = "tiroir";
    t.innerHTML = `<div class="tiroir-fond" data-fermer></div>
      <aside class="tiroir-boite" role="dialog" aria-modal="true" aria-labelledby="tiroir-titre">
        <header class="tiroir-tete"><div><div class="sous">Dérive des données · détail</div><h2 id="tiroir-titre">${e(feature)}</h2></div>
          <button type="button" class="btn-icone" data-fermer aria-label="Fermer le détail"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M6 6l12 12M18 6L6 18"/></svg></button></header>
        <div class="tiroir-corps"><div class="squelette" style="height:90px"></div><div class="squelette" style="height:220px;margin-top:14px"></div></div>
      </aside>`;
    t._retour = declencheur;
    t._clavier = (ev) => {
      if (ev.key === "Escape") { ev.stopPropagation(); fermerTiroir(); }
      if (ev.key === "Tab") {   // le focus reste dans le panneau
        const f = [...t.querySelectorAll("button, a[href], [tabindex]:not([tabindex='-1'])")];
        if (!f.length) return;
        if (ev.shiftKey && document.activeElement === f[0]) { ev.preventDefault(); f[f.length - 1].focus(); }
        else if (!ev.shiftKey && document.activeElement === f[f.length - 1]) { ev.preventDefault(); f[0].focus(); }
      }
    };
    document.addEventListener("keydown", t._clavier);
    t.addEventListener("click", (ev) => { if (ev.target.closest("[data-fermer]")) fermerTiroir(); });
    document.body.appendChild(t);
    t.querySelector(".tiroir-tete .btn-icone").focus();

    const corps = t.querySelector(".tiroir-corps");
    let d;
    try { d = await api(`/api/modele/derive/${encodeURIComponent(feature)}`); } catch (err) { corps.innerHTML = erreur(err); return; }
    if (!document.body.contains(t)) return;

    const enPct = /rate/.test(feature);
    const fv = (v) => (v == null ? "—" : enPct ? pct(v, Math.abs(v) < 0.1 ? 1 : 0) : dec(v, Math.abs(v) >= 100 ? 0 : Math.abs(v) >= 10 ? 1 : 2));
    const det = d.detail;
    const lente = d.type === "lente";
    const rang = importance.findIndex((x) => x.feature === feature);

    // Tranches : étiquettes lisibles, parts entraînement / récentes, contribution au PSI
    let tranches = [];
    if (det && det.genre === "numerique") {
      const b = det.bornes;
      tranches = det.attendu.map((a, i) => ({
        nom: i === 0 ? `< ${fv(b[0])}` : i === b.length ? `≥ ${fv(b[b.length - 1])}` : `${fv(b[i - 1])} – ${fv(b[i])}`,
        attendu: a, observe: det.observe[i], contribution: det.contribution[i],
      }));
    } else if (det) {
      tranches = det.categories.map((c, i) => ({ nom: c, attendu: det.attendu[i], observe: det.observe[i], contribution: det.contribution[i] }));
    } else if (d.reference) {
      const ref = d.reference;
      tranches = ref.bornes
        ? ref.parts.map((a, i) => ({ nom: i === 0 ? `< ${fv(ref.bornes[0])}` : i === ref.bornes.length ? `≥ ${fv(ref.bornes[ref.bornes.length - 1])}` : `${fv(ref.bornes[i - 1])} – ${fv(ref.bornes[i])}`, attendu: a, observe: null, contribution: null }))
        : Object.entries(ref.parts).sort((x, y) => y[1] - x[1]).slice(0, 15).map(([k, a]) => ({ nom: k, attendu: a, observe: null, contribution: null }));
    }
    const totalContrib = tranches.reduce((s, x) => s + (x.contribution || 0), 0) || 1;
    const pire = det ? [...tranches].sort((x, y) => (y.contribution || 0) - (x.contribution || 0))[0] : null;

    // Sens du décalage (variables numériques) : rang moyen de tranche, entraînement contre récent
    let sens = "";
    if (det && det.genre === "numerique") {
      const moyen = (parts) => parts.reduce((s, p, i) => s + p * i, 0);
      const ecart = moyen(det.observe) - moyen(det.attendu);
      sens = Math.abs(ecart) < 0.3 ? "Les valeurs sont dispersées autrement, sans décalage net vers le haut ou le bas."
        : ecart > 0 ? "Les valeurs récentes sont <b>plus élevées</b> qu'à l'entraînement." : "Les valeurs récentes sont <b>plus basses</b> qu'à l'entraînement.";
    }
    const verdict = d.alerte
      ? `<div class="verdict critique">${ICONES.critique}<div><b>En alerte.</b> Sur les ${det?.jours || 7} derniers jours, la répartition de cette variable s'écarte nettement de celle de l'entraînement (PSI ${dec(d.psi, 2)}, seuil ${dec(d.seuil, 2)}). Le modèle reçoit des valeurs qu'il a peu vues : ses prédictions peuvent être moins fiables.</div></div>`
      : lente && d.psi > d.seuil
        ? `<div class="verdict neutre">${ICONES.neutre}<div><b>PSI élevé mais attendu.</b> Variable lente (moyenne sur 30 jours ou météo) : sur une semaine elle varie peu, donc sa répartition diffère forcément de celle d'une année entière d'entraînement. Elle est suivie sans déclencher d'alerte.</div></div>`
        : `<div class="verdict ok">${ICONES.ok}<div><b>Stable.</b> La répartition récente reste proche de l'entraînement (PSI ${dec(d.psi, 2)} sous le seuil de ${dec(d.seuil, 2)}).</div></div>`;

    const jauge = Math.min(100, (d.psi / (d.seuil * 4)) * 100), marque = 25;
    const echelle = Math.max(...tranches.map((x) => Math.max(x.attendu || 0, x.observe || 0)), 0.01);
    const lignesTranches = tranches.map((x) => {
      const delta = x.observe == null ? null : (x.observe - x.attendu) * 100;
      const part = x.contribution == null ? null : Math.max(0, x.contribution) / totalContrib;
      return `<div class="tranche${pire && x === pire && d.psi > 0.1 ? " pire" : ""}">
          <div class="tranche-nom" title="${e(x.nom)}">${e(x.nom)}</div>
          <div class="tranche-barres">
            <div class="b ref" style="width:${(100 * x.attendu) / echelle}%"></div>
            ${x.observe == null ? "" : `<div class="b obs" style="width:${(100 * x.observe) / echelle}%"></div>`}
          </div>
          <div class="tranche-val"><span>${pct(x.attendu, 1)}</span>${x.observe == null ? "" : `<span class="obs">${pct(x.observe, 1)}</span>`}</div>
          <div class="tranche-delta ${delta == null ? "" : delta > 0.5 ? "hausse" : delta < -0.5 ? "baisse" : ""}">${delta == null ? "" : `${delta > 0 ? "+" : ""}${dec(delta, 1)} pt`}</div>
          <div class="tranche-part">${part == null ? "" : `<i style="width:${Math.round(part * 100)}%"></i><span>${pct(part, 0)}</span>`}</div>
        </div>`;
    }).join("");

    corps.innerHTML = `
      <p class="tiroir-nom">${e(NOMS_FEATURES[feature] || "")}</p>
      ${verdict}
      <div class="grille g-3 tiroir-chiffres">
        <div class="carte tuile compacte"><div class="etiquette">PSI</div><div class="valeur">${dec(d.psi, 2)}</div>
          <div class="jauge" role="img" aria-label="PSI ${dec(d.psi, 2)} pour un seuil d'alerte de ${dec(d.seuil, 2)}"><i class="${d.alerte ? "critique" : lente ? "neutre" : "ok"}" style="width:${jauge}%"></i><b style="left:${marque}%"></b></div>
          <div class="note">seuil d'alerte ${dec(d.seuil, 2)}</div></div>
        <div class="carte tuile compacte"><div class="etiquette">Vols comparés</div><div class="valeur">${det ? compact(det.n) : "—"}</div><div class="note">${det ? `${det.jours} derniers jours avant le lot` : "détail non calculé"}</div></div>
        <div class="carte tuile compacte"><div class="etiquette">Poids dans le modèle</div><div class="valeur">${rang >= 0 ? `n° ${rang + 1}` : "—"}</div><div class="note">${rang >= 0 ? `${pct(importance[rang].valeur)} du gain XGBoost` : "hors des 15 variables principales"}</div></div>
      </div>
      <section class="tiroir-section">
        <h3>Répartition par tranche</h3>
        <p class="texte-2">${det ? `Part des vols dans chaque tranche, à l'entraînement et sur les ${det.jours} jours précédant le lot du ${e(heureFr(d.lot))}. La dernière colonne donne la part de chaque tranche dans le PSI.` : "Répartition à l'entraînement seulement : ce lot a été calculé avant l'enregistrement du détail. Relancer predict_upcoming_flights.py puis export_gold_to_postgres.py pour obtenir la comparaison."}</p>
        <div class="legende"><span><i style="background:var(--neutre)"></i>Entraînement</span>${det ? '<span><i style="background:var(--serie-2)"></i>7 derniers jours</span>' : ""}</div>
        <div class="tranches">${det ? '<div class="tranche entete-tranche"><div>Tranche</div><div></div><div>Entr. · Récent</div><div>Écart</div><div>Part du PSI</div></div>' : ""}${lignesTranches || '<div class="vide">Répartition indisponible.</div>'}</div>
        ${pire && d.psi > 0.1 ? `<p class="explication">La tranche <b>${e(pire.nom)}</b> pèse le plus : ${pct(pire.attendu, 1)} des vols à l'entraînement contre <b>${pct(pire.observe, 1)}</b> récemment, soit ${pct(Math.max(0, pire.contribution) / totalContrib, 0)} du PSI. ${sens}</p>` : sens ? `<p class="explication">${sens}</p>` : ""}
        ${det && det.recent && det.recent.moyenne != null ? `<dl class="cles"><dt>Moyenne récente</dt><dd>${fv(det.recent.moyenne)}</dd><dt>Médiane récente</dt><dd>${fv(det.recent.mediane)}</dd><dt>Étendue récente</dt><dd>${fv(det.recent.min)} → ${fv(det.recent.max)}</dd></dl>` : ""}
      </section>
      <section class="tiroir-section">
        <h3>Historique du PSI</h3>
        ${d.historique.length >= 2 ? '<div id="tiroir-hist"></div>' : `<p class="texte-2">Un seul lot de prédiction calculé pour l'instant (${e(heureFr(d.historique[0].lot))}). La courbe apparaîtra avec les lots suivants.</p>`}
      </section>
      <section class="tiroir-section">
        <h3>Que faire ?</h3>
        <ul class="conseils">${d.alerte ? `
          <li>Vérifier si la période est atypique (vacances, météo, incident) : une dérive passagère n'impose pas de réentraîner.</li>
          <li>Suivre la précision réelle des prédictions dans <a href="#/predictions">Vols à risque</a> : c'est elle qui dit si la dérive dégrade le modèle.</li>
          <li>Si l'alerte persiste sur plusieurs lots, réentraîner le modèle avec des données plus récentes.</li>`
        : lente ? "<li>Rien à faire : ce PSI élevé vient de la nature de la variable, pas d'un changement des vols.</li>"
        : "<li>Rien à faire : la variable se comporte comme à l'entraînement.</li>"}</ul>
      </section>`;
    if (d.historique.length >= 2) {
      G.courbes(document.getElementById("tiroir-hist"), { titre: "PSI par lot", hauteur: 160, aire: true, lisse: false,
        series: [{ nom: "PSI", couleur: couleur(d.alerte ? "--critique" : "--serie-1"), points: d.historique.map((h) => ({ x: new Date(h.lot).getTime(), y: h.psi })) }],
        formatY: (v) => dec(v, 2), formatX: (x) => dateFr(x, { day: "numeric", month: "short" }), formatBulleX: (x) => heureFr(x) });
    }
  }

  // =====================================================================  TEMPS RÉEL
  let heuresTR = 6;
  async function tempsReel() {
    const seg = [1, 6, 24].map((h) => `<button data-h="${h}" aria-pressed="${h === heuresTR}">${h} h</button>`).join("");
    page.innerHTML = entete("Temps réel", "Flux OpenSky : avions au-dessus des États-Unis, relevés toutes les 90 s et traités par Spark Streaming", `<div class="segment" role="group" aria-label="Période">${seg}</div>`) +
      '<div class="grille g-6" id="tuiles"></div>' +
      `<div class="grille">${carte("c-avions", "Avions suivis", "Nombre d'avions par relevé OpenSky, selon qu'ils sont en vol ou au sol (données Prometheus, conservées 7 jours)")}</div>` +
      `<div class="grille g-2">${carte("c-debit", "Débit de traitement", "Messages Kafka écrits dans Delta, par seconde (moyenne 10 min)")}${carte("c-latence", "Latence de traitement", "Délai entre la réception d'un relevé et son écriture en Silver")}</div>`;
    page.querySelectorAll(".segment button").forEach((b) => b.addEventListener("click", () => { heuresTR = +b.dataset.h; tempsReel(); }));
    const charger = async () => {
      let t;
      try { t = await api(`/api/temps-reel?heures=${heuresTR}`); } catch (err) { par("tuiles").innerHTML = erreur(err); return; }
      const frais = t.age_tour_s != null && t.age_tour_s < 300;
      const fraisLot = t.age_lot_s != null && t.age_lot_s < 300;
      par("tuiles").innerHTML =
        tuile(frais ? statut("ok", "Producteur actif") : statut("critique", "Producteur arrêté"), nombre(t.avions), `avions dont ${nombre(t.en_vol)} en vol · relevé il y a ${duree(t.age_tour_s)}`, "", "compacte") +
        tuile(fraisLot ? statut("ok", "Streaming actif") : statut("critique", "Streaming arrêté"), duree(t.age_lot_s), "depuis le dernier lot", "", "compacte") +
        tuile("Débit", dec(t.debit_msg_s, 1), "messages / s", "", "compacte") +
        tuile("Latence", duree(t.latence_s), "relevé → Silver", "", "compacte") +
        tuile("File Kafka", nombre(t.messages_en_attente), "messages pas encore traités", "", "compacte") +
        tuile("Crédits OpenSky", nombre(t.credits), `restants aujourd'hui · ${nombre(t.erreurs_api_1h || 0)} erreur(s) API en 1 h`, "", "compacte");
      const fx = (x) => new Date(x).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });
      const fbx = (x) => new Date(x).toLocaleString("fr-FR", { weekday: "short", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
      const tracer = (id, pts, fy, nom) => G.courbes(zone(id), { titre: nom, hauteur: 220, aire: true, series: [{ nom, couleur: couleur("--serie-1"), points: pts }], formatY: fy, formatX: fx, formatBulleX: fbx });
      G.courbes(zone("c-avions"), { titre: "Avions suivis", hauteur: 240, formatX: fx, formatBulleX: fbx, formatY: (v) => nombre(v),
        series: [{ nom: "En vol", couleur: couleur("--serie-1"), points: t.series.en_vol }, { nom: "Au sol", couleur: couleur("--serie-2"), points: t.series.au_sol }] });
      tracer("c-debit", t.series.debit, (v) => dec(v, 0), "Messages / s");
      tracer("c-latence", t.series.latence, (v) => `${dec(v, 0)} s`, "Latence");
      document.getElementById("maj").textContent = `Actualisé à ${new Date().toLocaleTimeString("fr-FR")}`;
    };
    await charger();
    repeter(charger, 30000);
  }

  // =====================================================================  SUIVI DES AVIONS (carte)
  // Leaflet n'est chargé que sur cette page (CDN, version figée, contrôle d'intégrité)
  let promesseLeaflet = null;
  function chargerLeaflet() {
    if (window.L) return Promise.resolve(window.L);
    if (promesseLeaflet) return promesseLeaflet;
    promesseLeaflet = new Promise((ok, ko) => {
      const css = document.createElement("link");
      Object.assign(css, { rel: "stylesheet", href: "https://unpkg.com/leaflet@1.9.4/dist/leaflet.css",
        integrity: "sha256-p4NxAoJBhIIN+hmNHrzRCf9tD/miZyoHS5obTRR9BMY=", crossOrigin: "" });
      const js = document.createElement("script");
      Object.assign(js, { src: "https://unpkg.com/leaflet@1.9.4/dist/leaflet.js",
        integrity: "sha256-20nQCchB9co0qIjJZRGuk2/Z9VM+kNiyxNV1lvTlZBo=", crossOrigin: "" });
      js.onload = () => ok(window.L);
      js.onerror = () => { promesseLeaflet = null; ko(new Error("bibliothèque de carte (Leaflet) injoignable : connexion internet requise")); };
      document.head.append(css, js);
    });
    return promesseLeaflet;
  }
  const etatSuivi = { choisi: null, recherche: "", compagnie: "" };

  // Fiche « vol » : avion (adsbdb), numéro de vol, départ et arrivée avec la source de chaque information
  function blocVol(v) {
    const i = v.infos || {}, r = i.route, a = i.avion;
    const aero = (x) => x ? `<b>${e(x.code)}</b> <span class="texte-2">${e(x.ville || x.nom || "")}</span>` : '<span class="texte-2">inconnu</span>';
    let depart = null, sourceDepart = "", arrivee = null, sourceArrivee = "";
    if (r && r.coherente) { depart = r.origine; sourceDepart = "route prévue, confirmée par la position"; }
    else if (i.depart_observe) { depart = i.depart_observe; sourceDepart = `décollage observé à ${new Date(i.depart_observe.heure + "Z").toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit", timeZone: "UTC" })} UTC`; }
    if (v.eta) {
      arrivee = { code: v.eta.aeroport, ville: v.eta.aeroport_infos && v.eta.aeroport_infos.ville };
      sourceArrivee = r && r.coherente ? (r.destination.code === v.eta.aeroport ? "devinée par le modèle, conforme à la route prévue" : `devinée par le modèle (route prévue : ${e(r.destination.code)})`) : "devinée par le modèle en approche";
    } else if (r && r.coherente) { arrivee = r.destination; sourceArrivee = "route prévue, confirmée par la position"; }
    const avertissement = r && !r.coherente
      ? `<p class="texte-2" style="margin:8px 0 0;font-size:13px">${ICONES.attention.replace("<svg", '<svg width="13" height="13" style="vertical-align:-2px;color:#c98a00"')} La base de routes annonce ${e(r.origine.code)} → ${e(r.destination.code)}, ${r.sens_inverse ? "mais l'avion vole dans le sens inverse" : "mais l'avion est loin de ce trajet"} : route non retenue (base périmée ou numéro de vol réutilisé).</p>` : "";
    return `<div class="texte-2" style="margin-top:4px">${e(i.numero_vol || v.callsign || "")}${i.compagnie ? ` · ${e(i.compagnie)}` : ` · ${e(v.compagnie)}`}</div>
      <div style="margin-top:6px">${a ? `<b>${e(a.modele || a.type_oaci || "")}</b>${a.immatriculation ? ` <span class="texte-2">· ${e(a.immatriculation)}</span>` : ""}` : '<span class="texte-2">Type d\'avion inconnu</span>'}</div>
      <div class="route-vol">
        <div><div class="sous">Départ</div><div class="aero">${aero(depart)}</div><small>${sourceDepart || "hors de l'historique (3 h)"}</small></div>
        <div class="fleche" aria-hidden="true"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M2 16l20-8-6 12-3-5-5 3 1-4z"/></svg></div>
        <div><div class="sous">Arrivée</div><div class="aero">${aero(arrivee)}</div><small>${sourceArrivee || "pas encore en approche"}</small></div>
      </div>${avertissement}`;
  }

  async function suiviPage() {
    page.innerHTML = entete("Suivi des avions", "Position en direct des avions de compagnies américaines, à partir du flux OpenSky (relevé toutes les 90 s)") +
      '<div class="grille g-4" id="tuiles"></div>' +
      `<div class="suivi"><section class="carte"><div class="legende-carte">
          <span><i style="background:${couleur("--serie-1")}"></i>En vol</span><span><i style="background:${couleur("--serie-2")}"></i>En approche (ETA prédit)</span>
          <span><i style="background:${couleur("--encre-3")}"></i>Au sol</span><span class="texte-2">Cliquer sur un avion pour voir sa trajectoire</span></div>
          <div class="carte-geo" id="carte-geo" role="application" aria-label="Carte des avions"></div></section>
        <div class="panneau"><section class="carte" id="c-recherche"><div class="carte-tete"><div><h2>Trouver un vol</h2><div class="sous">Indicatif (ex. DAL, UAL1579) ou compagnie</div></div></div>
          <div class="filtres" style="margin-bottom:10px"><input type="search" id="s-rech" placeholder="Indicatif…" aria-label="Rechercher un vol" style="flex:1">
          <select id="s-cie" aria-label="Compagnie"><option value="">Toutes</option></select></div><div class="resultats" id="s-res"></div></section>
          ${carte("c-vol", "Vol sélectionné", "", false, '<div class="vide">Aucun vol sélectionné.</div>')}</div></div>`;
    par("s-rech").value = etatSuivi.recherche;

    let L;
    try { L = await chargerLeaflet(); } catch (err) { par("carte-geo").innerHTML = erreur(err); return; }
    if (!document.getElementById("carte-geo")) return;   // page quittée pendant le chargement
    // Fond Esri « Canvas » gris (sans clé), clair ou sombre selon le thème, avec les noms de lieux par-dessus
    const sombre = document.documentElement.dataset.theme === "dark";
    const carteL = L.map("carte-geo", { worldCopyJump: true, zoomSnap: 0.25, zoomControl: false });
    L.control.zoom({ position: "bottomright" }).addTo(carteL);
    const fondEsri = (nom) => `https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/${nom}/MapServer/tile/{z}/{y}/{x}`;
    L.tileLayer(fondEsri(sombre ? "World_Dark_Gray_Base" : "World_Light_Gray_Base"), {
      maxZoom: 12, attribution: 'Fond &copy; <a href="https://www.esri.com">Esri</a>, HERE, Garmin, &copy; contributeurs OpenStreetMap · positions OpenSky Network',
    }).addTo(carteL);
    L.tileLayer(fondEsri(sombre ? "World_Dark_Gray_Reference" : "World_Light_Gray_Reference"), { maxZoom: 12, opacity: 0.7, pane: "shadowPane" }).addTo(carteL);
    carteL.invalidateSize();
    carteL.fitBounds([[24.5, -125], [49.5, -66.5]], { padding: [8, 8] });
    const coucheTrace = L.layerGroup().addTo(carteL);
    let avions = [], visibles = [];

    const couleurAvion = (a) => (a.au_sol ? couleur("--encre-3") : a.eta_min != null ? couleur("--serie-2") : couleur("--serie-1"));
    const libelle = (a) => `${e(a.callsign || a.icao24)} · ${e(a.compagnie)}`;

    // Couche canvas dédiée : une silhouette d'avion orientée selon le cap, pour ~3 000 avions sans ralentir la carte.
    // Survol et clic : avion le plus proche du pointeur, à moins de 10 px.
    const SILHOUETTE = new Path2D("M0,-7 L1.2,-2.2 L6.5,1.2 L6.5,2.6 L1.2,1.1 L0.9,4.6 L2.6,6 L2.6,7 L0,6.2 L-2.6,7 L-2.6,6 L-0.9,4.6 L-1.2,1.1 L-6.5,2.6 L-6.5,1.2 L-1.2,-2.2 Z");
    const CoucheAvions = L.Layer.extend({
      onAdd(map) {
        this._toile = L.DomUtil.create("canvas", "couche-avions leaflet-zoom-hide");
        map.getPanes().overlayPane.appendChild(this._toile);
        map.on("move resize zoomend viewreset", this.redessiner, this);
        this.redessiner();
      },
      onRemove(map) { this._toile.remove(); map.off("move resize zoomend viewreset", this.redessiner, this); },
      redessiner() {
        const map = this._map;
        if (!map) return;
        const taille = map.getSize(), r = Math.min(2, devicePixelRatio || 1), c = this._toile;
        L.DomUtil.setPosition(c, map.containerPointToLayerPoint([0, 0]));
        if (c.width !== taille.x * r || c.height !== taille.y * r) {
          c.width = taille.x * r; c.height = taille.y * r;
          c.style.width = `${taille.x}px`; c.style.height = `${taille.y}px`;
        }
        const ctx = c.getContext("2d");
        ctx.setTransform(r, 0, 0, r, 0, 0);
        ctx.clearRect(0, 0, taille.x, taille.y);
        // Petits avions à l'échelle du pays (~2 500 à l'écran), plus grands quand on zoome sur une région
        const echelle = Math.max(0.5, Math.min(1.35, map.getZoom() * 0.14 - 0.02));
        const contour = couleur("--surface");
        let choisi = null;
        for (const a of visibles) {
          const p = map.latLngToContainerPoint([a.lat, a.lon]);
          a._x = p.x; a._y = p.y;
          if (p.x < -10 || p.y < -10 || p.x > taille.x + 10 || p.y > taille.y + 10) continue;
          if (a.icao24 === etatSuivi.choisi) { choisi = a; continue; }
          ctx.fillStyle = couleurAvion(a);
          if (a.au_sol) { ctx.beginPath(); ctx.arc(p.x, p.y, 1.8, 0, 6.2832); ctx.fill(); continue; }
          ctx.save();
          ctx.translate(p.x, p.y); ctx.rotate(((a.cap || 0) * Math.PI) / 180); ctx.scale(echelle, echelle);
          ctx.lineWidth = 1.4 / echelle; ctx.strokeStyle = contour;
          ctx.stroke(SILHOUETTE); ctx.fill(SILHOUETTE);
          ctx.restore();
        }
        if (choisi) {   // l'avion choisi : dessiné en dernier, plus grand, avec un halo
          const { _x: x, _y: y } = choisi;
          ctx.fillStyle = avecOpacite(couleurAvion(choisi), 0.22);
          ctx.beginPath(); ctx.arc(x, y, 17, 0, 6.2832); ctx.fill();
          ctx.save();
          ctx.translate(x, y); ctx.rotate(((choisi.cap || 0) * Math.PI) / 180); ctx.scale(2, 2);
          ctx.lineWidth = 1; ctx.strokeStyle = couleur("--encre"); ctx.fillStyle = couleurAvion(choisi);
          ctx.stroke(SILHOUETTE); ctx.fill(SILHOUETTE);
          ctx.restore();
        }
      },
      proche(pt) {
        let meilleur = null, d2 = 100;
        for (const a of visibles) {
          if (a._x == null) continue;
          const d = (a._x - pt.x) ** 2 + (a._y - pt.y) ** 2;
          if (d < d2) { d2 = d; meilleur = a; }
        }
        return meilleur;
      },
    });
    // Couleur CSS (#rrggbb) avec opacité, pour le halo
    function avecOpacite(hex, alpha) {
      const h = hex.replace("#", "");
      if (h.length !== 6) return hex;
      return `rgba(${parseInt(h.slice(0, 2), 16)},${parseInt(h.slice(2, 4), 16)},${parseInt(h.slice(4, 6), 16)},${alpha})`;
    }
    const coucheAvions = new CoucheAvions().addTo(carteL);
    const elCarte = document.getElementById("carte-geo");
    carteL.on("mousemove", (ev) => {
      const a = coucheAvions.proche(ev.containerPoint);
      elCarte.classList.toggle("survol-avion", !!a);
      if (!a) return G.cacherBulle();
      G.montrerBulle(`<div class="t">${libelle(a)}</div>` +
        (a.au_sol ? '<div class="l"><span>État</span><b>au sol</b></div>'
          : `<div class="l"><span>Altitude</span><b>${nombre(a.altitude_m)} m</b></div><div class="l"><span>Vitesse</span><b>${nombre(a.vitesse_kmh)} km/h</b></div><div class="l"><span>Cap</span><b>${nombre(a.cap)}°</b></div>`) +
        (a.eta_min != null ? `<div class="l"><span>Vers ${e(a.aeroport)}</span><b>${dec(a.eta_min, 0)} min</b></div>` : ""),
        ev.originalEvent.clientX, ev.originalEvent.clientY);
    });
    carteL.on("mouseout movestart", () => { G.cacherBulle(); elCarte.classList.remove("survol-avion"); });
    carteL.on("click", (ev) => { const a = coucheAvions.proche(ev.containerPoint); if (a) choisir(a.icao24, true); });

    function dessinerAvions() {
      const q = etatSuivi.recherche.trim().toUpperCase();
      visibles = avions.filter((a) => (!etatSuivi.compagnie || a.compagnie === etatSuivi.compagnie) && (!q || (a.callsign || "").includes(q)));
      coucheAvions.redessiner();
    }

    function listeResultats() {
      const q = etatSuivi.recherche.trim().toUpperCase();
      const l = avions.filter((a) => (!etatSuivi.compagnie || a.compagnie === etatSuivi.compagnie) && (!q || (a.callsign || "").includes(q)))
        .sort((a, b) => (a.callsign || "").localeCompare(b.callsign || ""));
      par("s-res").innerHTML = (!q && !etatSuivi.compagnie) ? '<div class="texte-2">Taper un indicatif ou choisir une compagnie.</div>' :
        l.slice(0, 50).map((a) => `<button data-icao="${e(a.icao24)}" aria-pressed="${a.icao24 === etatSuivi.choisi}"><span><b>${e(a.callsign || a.icao24)}</b> <small>${e(a.compagnie)}</small></span>
          <small>${a.au_sol ? "au sol" : a.eta_min != null ? `→ ${e(a.aeroport)} · ${dec(a.eta_min, 0)} min` : `${nombre(a.altitude_m)} m`}</small></button>`).join("") +
        (l.length > 50 ? `<div class="texte-2">… ${l.length - 50} autres : préciser la recherche</div>` : "") +
        (!l.length ? '<div class="texte-2">Aucun avion ne correspond.</div>' : "");
      par("s-res").querySelectorAll("button").forEach((b) => b.addEventListener("click", () => choisir(b.dataset.icao, true)));
    }

    async function choisir(icao, centrer = false) {
      etatSuivi.choisi = icao;
      dessinerAvions(); listeResultats();
      let v;
      try { v = await api(`/api/suivi/${encodeURIComponent(icao)}`); } catch (err) { zone("c-vol").innerHTML = erreur(err); return; }
      if (etatSuivi.choisi !== icao) return;
      coucheTrace.clearLayers();
      // Trajectoire découpée aux trous de plus de 10 min (avion hors couverture)
      const morceaux = [[]];
      v.trace.forEach((p, i) => {
        if (i && new Date(p[0]) - new Date(v.trace[i - 1][0]) > 600000) morceaux.push([]);
        morceaux[morceaux.length - 1].push([p[1], p[2]]);
      });
      morceaux.filter((m) => m.length > 1).forEach((m) => L.polyline(m, { color: couleur("--serie-1"), weight: 2, opacity: 0.9 }).addTo(coucheTrace));
      // Route prévue (adsbdb) en pointillés, seulement si la position observée la confirme
      const r = v.infos && v.infos.route;
      if (r && r.coherente) {
        L.polyline([[r.origine.lat, r.origine.lon], [r.destination.lat, r.destination.lon]],
          { color: couleur("--encre-3"), weight: 1.5, dashArray: "5 6", opacity: 0.9 }).addTo(coucheTrace);
        [r.origine, r.destination].forEach((a) => L.circleMarker([a.lat, a.lon], { radius: 5, weight: 2, color: couleur("--encre"), fillColor: couleur("--surface"), fillOpacity: 1 })
          .bindTooltip(`<b>${e(a.code)}</b> · ${e(a.ville || a.nom)}`, { permanent: true, direction: "right", offset: [6, 0], className: "etiquette-aeroport" }).addTo(coucheTrace));
      }
      const d = v.dernier;
      if (centrer) {
        // Cadrage sur tout le vol : trajectoire du vol en cours, route prévue confirmée, destination devinée
        const zoneVol = L.latLngBounds(morceaux[morceaux.length - 1].concat([[d.lat, d.lon]]));
        if (r && r.coherente) zoneVol.extend([[r.origine.lat, r.origine.lon], [r.destination.lat, r.destination.lon]]);
        const dest = v.eta && v.eta.aeroport_infos;
        if (dest) zoneVol.extend([dest.lat, dest.lon]);
        carteL.flyToBounds(zoneVol, { padding: [40, 40], maxZoom: 8, duration: 0.6 });
      }
      const debut = v.trace[0][0], fin = v.trace[v.trace.length - 1][0];
      zone("c-vol").innerHTML = `<div style="display:flex;justify-content:space-between;align-items:baseline;gap:8px"><h3 style="margin:0;font-size:20px">${e(v.callsign || v.icao24)}</h3>
          <span>${d.au_sol ? statut("neutre", "Au sol") : v.eta ? statut("attention", "En approche") : statut("ok", "En vol")}</span></div>
        ${blocVol(v)}
        <dl class="cles" style="margin:12px 0"><dt>Transpondeur</dt><dd>${e(v.icao24)}</dd>
          <dt>Altitude</dt><dd>${nombre(d.altitude_m)} m</dd><dt>Vitesse sol</dt><dd>${nombre(d.vitesse_kmh)} km/h · cap ${nombre(d.cap)}°</dd>
          <dt>Taux vertical</dt><dd>${dec(d.vitesse_verticale_ms, 1)} m/s</dd><dt>Dernier relevé</dt><dd>${e(heureFr(d.snapshot_time + "Z"))}</dd>
          ${v.eta ? `<dt>Destination</dt><dd><b>${e(v.eta.aeroport)}</b> à ${dec(v.eta.dist_km, 0)} km</dd><dt>Atterrissage prévu</dt><dd><b>dans ${dec(v.eta.eta_min, 1)} min</b> (${e(new Date(v.eta.heure_atterrissage_prevue + "Z").toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit", timeZone: "UTC" }))} UTC)</dd>` : ""}
        </dl><div class="sous">Profil d'altitude · ${v.trace.length} positions, ${e(heureFr(debut + "Z"))} → ${e(heureFr(fin + "Z"))}</div><div class="profil" id="profil"></div>`;
      G.courbes(document.getElementById("profil"), { titre: "Altitude", hauteur: 150, aire: true, etiquetteFin: false,
        series: [{ nom: "Altitude", couleur: couleur("--serie-1"), // altitude barométrique parfois < 0 au sol (effet de la pression) : ramenée à 0
          points: v.trace.filter((p) => p[3] != null).map((p) => ({ x: new Date(p[0] + "Z").getTime(), y: Math.max(0, p[3]) })) }],
        formatY: (y) => `${dec(y / 1000, y % 1000 ? 1 : 0)} km`, formatBulleY: (y) => `${nombre(y)} m`,
        formatX: (x) => new Date(x).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" }),
        formatBulleX: (x) => new Date(x).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" }) });
    }

    par("s-rech").addEventListener("input", (ev) => { etatSuivi.recherche = ev.target.value; dessinerAvions(); listeResultats(); });
    par("s-cie").addEventListener("change", (ev) => { etatSuivi.compagnie = ev.target.value; dessinerAvions(); listeResultats(); });

    const charger = async () => {
      let d;
      try { d = await api("/api/suivi"); } catch (err) { par("tuiles").innerHTML = erreur(err); return; }
      avions = d.avions.map((r) => Object.fromEntries(d.colonnes.map((c, i) => [c, r[i]])));
      const enVol = avions.filter((a) => !a.au_sol), approche = avions.filter((a) => a.eta_min != null);
      const frais = d.age_s != null && d.age_s < 300;
      par("tuiles").innerHTML =
        tuile(frais ? statut("ok", "Positions à jour") : statut("critique", d.releve ? "Positions anciennes" : "Aucune position"), d.releve ? duree(d.age_s) : "—", "depuis le dernier relevé", "", "compacte") +
        tuile("Avions de compagnies", nombre(avions.length), `${nombre(new Set(avions.map((a) => a.compagnie)).size)} compagnies`, "", "compacte") +
        tuile("En vol", nombre(enVol.length), `${nombre(avions.length - enVol.length)} au sol`, "", "compacte") +
        tuile("En approche", nombre(approche.length), "avec un atterrissage prédit", "", "compacte");
      const sel = par("s-cie");
      if (sel.options.length <= 1) {
        [...new Set(avions.map((a) => a.compagnie))].sort().forEach((c) => sel.add(new Option(c, c)));
        sel.value = etatSuivi.compagnie;
      }
      dessinerAvions(); listeResultats();
      if (etatSuivi.choisi && avions.some((a) => a.icao24 === etatSuivi.choisi)) choisir(etatSuivi.choisi);
      document.getElementById("maj").textContent = `Actualisé à ${new Date().toLocaleTimeString("fr-FR")}`;
    };
    await charger();
    repeter(charger, 60000);
  }

  // =====================================================================  ARRIVÉES (prototype ETA)
  const etatArr = { recherche: "", aeroport: "", page: 0 };
  async function arriveesPage() {
    page.innerHTML = entete("Arrivées en temps réel", 'Prototype : heure d\'atterrissage prédite pour les avions de compagnies en approche, à partir du flux OpenSky <span class="pastille bleu">prototype</span>') +
      '<div class="grille g-6" id="tuiles"></div>' +
      `<div class="grille">${carte("c-arr", "Prochains atterrissages")}</div>` +
      `<div class="grille g-2">${carte("c-charge", "Arrivées prévues par aéroport", "Avions en approche qui doivent se poser dans les 30 prochaines minutes", true)}${carte("c-eta-modele", "Le modèle ETA", "Comparé à l'estimation simple distance ÷ vitesse sol, sur les atterrissages les plus récents (jamais vus à l'entraînement)")}</div>` +
      `<div class="grille">${carte("c-reel", "Précision mesurée en conditions réelles", "Chaque prédiction comparée à l'atterrissage observé ensuite · erreur moyenne par heure de prédiction, quand l'avion s'est posé à l'aéroport deviné", true)}</div>` +
      `<div class="grille">${carte("c-logique", "Comment ça marche")}</div>`;
    zone("c-logique").innerHTML = `<ol style="margin:0;padding-left:20px;line-height:1.7">
        <li><b>Approche</b> : avion de compagnie en vol, en descente (vitesse verticale &lt; −1,5 m/s) et sous 6 000 m.</li>
        <li><b>Destination devinée</b> : l'aéroport le plus proche situé dans l'axe de l'avion (écart de cap ≤ 30°, à moins de 300 km).</li>
        <li><b>ETA</b> : un modèle XGBoost prédit les minutes restantes à partir de la distance, de l'écart de cap, de l'altitude, des vitesses, de l'heure et de l'aéroport.</li>
        <li><b>Apprentissage</b> : la réponse est l'atterrissage réellement observé dans OpenSky (avion en vol puis au sol près d'un aéroport). Toutes les 60 s, <code>predict_eta_live.py</code> recalcule les ETA du dernier relevé.</li>
      </ol><p class="texte-2" style="margin:12px 0 0">Limite : quelques heures de flux seulement. Les chiffres sont indicatifs ; réentraîner avec <code>python spark_jobs/train_eta.py</code> après une semaine de collecte continue.</p>`;
    const charger = async () => {
      let d;
      try { d = await api("/api/arrivees"); } catch (err) { zone("c-arr").innerHTML = erreur(err); return; }
      const frais = d.age_s != null && d.age_s < 300;
      const dans15 = d.avions.filter((a) => a.eta_min <= 15).length;
      const t = d.modele && d.modele.test;
      par("tuiles").innerHTML =
        tuile(frais ? statut("ok", "Prédictions à jour") : statut("critique", d.releve ? "Prédictions anciennes" : "Aucune prédiction"), d.releve ? duree(d.age_s) : "—", "depuis le dernier relevé traité", "", "compacte") +
        tuile("Avions en approche", nombre(d.avions.length), `vers ${nombre(d.aeroports)} aéroports`, "", "compacte") +
        tuile("Atterrissages ≤ 15 min", nombre(dans15), "prévus par le modèle", "", "compacte") +
        tuile("Erreur moyenne", t ? dec(t.modele.mae_min, 1) : "—", t ? `min · contre ${dec(t.naif.mae_min, 1)} min en distance ÷ vitesse` : "modèle non entraîné", "", "compacte") +
        tuile("Précision ±3 min", t ? pct(t.modele.a_3min_pct / 100, 0) : "—", t ? `contre ${pct(t.naif.a_3min_pct / 100, 0)} en distance ÷ vitesse` : "", "", "compacte") +
        tuile("Destination juste", t ? pct(t.destination_juste_pct / 100, 0) : "—", t ? `des positions · ${pct(t.destination_juste_vols_pct / 100, 0)} des vols au dernier relevé` : "", "", "compacte");
      if (!d.avions.length) {
        zone("c-arr").innerHTML = '<div class="vide">Aucune prédiction. Lancer <code>python spark_jobs/predict_eta_live.py</code> (le flux OpenSky doit tourner).</div>';
      } else tableArrivees(d.avions);
      G.bascule(bouton("c-charge"), zone("c-charge"),
        (z) => G.barres(z, d.charge.map((c) => ({ nom: c.aeroport, valeur: c.dans_30, texte: `${c.dans_30}`,
          bulle: `<div class="t">${e(c.aeroport)}</div><div class="l"><span>Dans 15 min</span><b>${c.dans_15}</b></div><div class="l"><span>Dans 30 min</span><b>${c.dans_30}</b></div><div class="l"><span>En approche</span><b>${c.total}</b></div>` }))),
        (z) => G.tableau(z, [{ titre: "Aéroport", cle: "aeroport" }, { titre: "≤ 15 min", nb: true, cle: "dans_15" }, { titre: "≤ 30 min", nb: true, cle: "dans_30" }, { titre: "En approche", nb: true, cle: "total" }], d.charge));
      reelArrivees(d.reel);
      if (!d.modele) { zone("c-eta-modele").innerHTML = '<div class="vide">Modèle non entraîné : lancer <code>python spark_jobs/train_eta.py</code>.</div>'; return; }
      const m = d.modele;
      const lignes = [["Erreur moyenne (MAE)", "mae_min", (v) => `${dec(v, 2)} min`], ["Erreur médiane", "mediane_min", (v) => `${dec(v, 2)} min`],
        ["Prédictions à ±3 min", "a_3min_pct", (v) => pct(v / 100, 0)], ["Prédictions à ±5 min", "a_5min_pct", (v) => pct(v / 100, 0)]];
      zone("c-eta-modele").innerHTML = `<div class="tableau-cadre"><table><thead><tr><th>Sur ${nombre(t.positions)} positions de test</th><th class="nb">XGBoost</th><th class="nb">Distance ÷ vitesse</th></tr></thead><tbody>
          ${lignes.map(([n, k, f]) => `<tr><td>${n}</td><td class="nb"><b>${f(t.modele[k])}</b></td><td class="nb">${f(t.naif[k])}</td></tr>`).join("")}</tbody></table></div>
        <dl class="cles" style="margin:14px 0 10px"><dt>Données</dt><dd>${nombre(m.donnees.atterrissages)} atterrissages, ${nombre(m.donnees.positions)} positions en approche</dd>
          <dt>Période</dt><dd>${e(heureFr(m.donnees.debut))} → ${e(heureFr(m.donnees.fin))} UTC</dd><dt>Entraîné le</dt><dd>${e(heureFr(m.entraine_le))}</dd></dl>
        <div class="sous" style="margin-bottom:8px">Importance des variables</div><div id="eta-imp"></div>`;
      G.barres(document.getElementById("eta-imp"), m.importance.map(([f, v]) => ({ nom: f, valeur: v, texte: pct(v) })));
    };
    await charger();
    repeter(charger, 30000);
  }

  function reelArrivees(reel) {
    const z = zone("c-reel");
    if (!reel.length) { z.innerHTML = '<div class="vide">Pas encore d\'évaluation : elle est calculée toutes les 10 min par <code>predict_eta_live.py</code>.</div>'; return; }
    const somme = (k) => reel.reduce((t, r) => t + (r[k] || 0), 0);
    const pond = (k) => { let n = 0, t = 0; reel.forEach((r) => { if (r[k] != null) { n += r.destination_juste; t += r[k] * r.destination_juste; } }); return n ? t / n : null; };
    const obs = somme("observees"), justes = somme("destination_juste");
    const resume = `<div class="grille g-4" style="margin:0 0 16px">` +
      tuile("Erreur moyenne réelle", pond("mae_min") == null ? "—" : dec(pond("mae_min"), 1), `min · contre ${dec(pond("mae_naif_min"), 1)} min en distance ÷ vitesse`, "", "compacte") +
      tuile("Précision ±3 min", pct(pond("part_3min"), 0), `contre ${pct(pond("part_3min_naif"), 0)} en distance ÷ vitesse`, "", "compacte") +
      tuile("Destination juste", obs ? pct(justes / obs, 0) : "—", `sur ${nombre(obs)} prédictions suivies d'un atterrissage`, "", "compacte") +
      tuile("En attente", nombre(somme("en_attente")), `${nombre(somme("non_observees"))} atterrissage(s) jamais observé(s)`, "", "compacte") + "</div>";
    const pts = (k) => reel.filter((r) => r[k] != null).map((r) => ({ x: new Date(r.heure + "Z").getTime(), y: r[k] }));
    const fx = (x) => new Date(x).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit", timeZone: "UTC" });
    const fbx = (x) => new Date(x).toLocaleString("fr-FR", { weekday: "short", day: "numeric", hour: "2-digit", minute: "2-digit", timeZone: "UTC" }) + " UTC";
    z.innerHTML = resume + '<div id="reel-graphe"></div>';
    const g = document.getElementById("reel-graphe");
    G.bascule(bouton("c-reel"), g,
      (c) => G.courbes(c, { titre: "Erreur moyenne par heure", hauteur: 230, formatX: fx, formatBulleX: fbx, formatY: (v) => `${dec(v, 1)} min`,
        series: [{ nom: "Modèle", couleur: couleur("--serie-1"), points: pts("mae_min") }, { nom: "Distance ÷ vitesse", couleur: couleur("--serie-2"), points: pts("mae_naif_min") }] }),
      (c) => G.tableau(c, [{ titre: "Heure (UTC)", rendu: (r) => fbx(new Date(r.heure + "Z").getTime()) }, { titre: "Prédictions", nb: true, rendu: (r) => nombre(r.predictions) },
        { titre: "Atterrissages observés", nb: true, rendu: (r) => nombre(r.observees) }, { titre: "Destination juste", nb: true, rendu: (r) => nombre(r.destination_juste) },
        { titre: "Erreur modèle", nb: true, rendu: (r) => r.mae_min == null ? "—" : `${dec(r.mae_min, 2)} min` },
        { titre: "Erreur distance ÷ vitesse", nb: true, rendu: (r) => r.mae_naif_min == null ? "—" : `${dec(r.mae_naif_min, 2)} min` }], reel.slice().reverse()));
  }

  function tableArrivees(avions) {
    const cible = zone("c-arr");
    if (!cible.querySelector("#a-table")) {
      const aeros = [...new Set(avions.map((a) => a.aeroport))].sort();
      cible.innerHTML = `<div class="filtres" style="margin-bottom:12px">
          <input type="search" id="a-rech" placeholder="Vol, compagnie…" aria-label="Rechercher un vol">
          <select id="a-aero" aria-label="Aéroport"><option value="">Tous les aéroports</option>${aeros.map((c) => `<option>${e(c)}</option>`).join("")}</select>
        </div><div id="a-table"></div>`;
      cible.querySelector("#a-rech").value = etatArr.recherche;
      cible.querySelector("#a-aero").value = etatArr.aeroport;
      cible.querySelector("#a-rech").addEventListener("input", (ev) => { etatArr.recherche = ev.target.value; etatArr.page = 0; tableArrivees(avions); });
      cible.querySelector("#a-aero").addEventListener("change", (ev) => { etatArr.aeroport = ev.target.value; etatArr.page = 0; tableArrivees(avions); });
    }
    const q = etatArr.recherche.trim().toUpperCase();
    const l = avions.filter((a) => (!etatArr.aeroport || a.aeroport === etatArr.aeroport) && (!q || `${a.callsign} ${a.compagnie}`.toUpperCase().includes(q)));
    const parPage = 15, pages = Math.max(1, Math.ceil(l.length / parPage));
    etatArr.page = Math.min(etatArr.page, pages - 1);
    const morceau = l.slice(etatArr.page * parPage, (etatArr.page + 1) * parPage);
    const heure = (s) => new Date(s).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit", timeZone: "UTC" });
    const t = document.getElementById("a-table");
    t.innerHTML = `<div class="tableau-cadre"><table><thead><tr><th>Vol</th><th>Compagnie</th><th>Vers</th><th class="nb">Distance</th><th class="nb">Altitude</th><th class="nb">Descente</th>
        <th class="nb">ETA modèle</th><th class="nb">Distance ÷ vitesse</th><th class="nb">Atterrissage prévu (UTC)</th></tr></thead><tbody>
        ${morceau.map((a) => `<tr><td><b>${e(a.callsign)}</b></td><td>${e(a.compagnie)}</td><td><b>${e(a.aeroport)}</b></td>
          <td class="nb">${dec(a.dist_km, 0)} km</td><td class="nb">${nombre(a.altitude_m)} m</td><td class="nb">${dec(a.vitesse_verticale_ms, 1)} m/s</td>
          <td class="nb"><b>${dec(a.eta_min, 1)} min</b></td><td class="nb texte-2">${dec(a.eta_naif_min, 1)} min</td><td class="nb">${e(heure(a.heure_atterrissage_prevue))}</td></tr>`).join("")
          || '<tr><td colspan="9" class="vide">Aucun avion ne correspond aux filtres.</td></tr>'}
      </tbody></table></div>
      <div class="pagination"><span>${nombre(l.length)} avions en approche · page ${etatArr.page + 1} sur ${pages}</span>
        <div class="actions"><button class="btn petit" id="a-prec"${etatArr.page === 0 ? " disabled" : ""}>← Précédente</button><button class="btn petit" id="a-suiv"${etatArr.page >= pages - 1 ? " disabled" : ""}>Suivante →</button></div></div>`;
    t.querySelector("#a-prec").addEventListener("click", () => { etatArr.page--; tableArrivees(avions); });
    t.querySelector("#a-suiv").addEventListener("click", () => { etatArr.page++; tableArrivees(avions); });
  }

  // =====================================================================  PLATEFORME
  async function plateforme() {
    page.innerHTML = entete("Plateforme", "État des services, orchestration Airflow et accès aux outils", '<button class="btn" id="rafraichir">Actualiser</button>') +
      `<div class="grille">${carte("c-services", "Services")}</div>` +
      `<div class="grille">${carte("c-dags", "Pipelines Airflow", "Exécutions récentes : vert = succès, rouge = échec, jaune = en cours")}</div>` +
      `<div class="grille">${carte("c-outils", "Outils")}</div>`;
    document.getElementById("rafraichir").addEventListener("click", () => { chargerServices(); chargerDags(); });
    const chargerServices = () => api("/api/sante").then((s) => {
      zone("c-services").innerHTML = `<div class="services">${s.services.map((x) => `<div class="service">
          <div class="haut"><b>${e(x.nom)}</b>${statut(...STATUT_SERVICE[x.statut])}</div>
          <div class="role">${e(x.role)}</div><div class="detail">${e(x.detail)}</div>
          ${x.lien && surCeMac ? `<a href="${e(x.lien)}" target="_blank" rel="noopener">Ouvrir ↗</a>` : ""}</div>`).join("")}</div>
        <p class="texte-2" style="margin:12px 0 0">Vérifié à ${new Date(s.verifie_a).toLocaleTimeString("fr-FR")}</p>`;
    }).catch((err) => { zone("c-services").innerHTML = erreur(err); });
    const chargerDags = () => api("/api/airflow").then((a) => {
      if (a.erreur) { zone("c-dags").innerHTML = erreur(a.erreur); return; }
      G.tableau(zone("c-dags"), [
        { titre: "Pipeline", rendu: (d) => `<b>${e(d.id)}</b><div class="texte-2" style="white-space:normal;max-width:420px">${e(d.description || "")}</div>` },
        { titre: "État", rendu: (d) => (d.en_pause ? statut("neutre", "En pause") : statut("ok", "Actif")) },
        { titre: "Planification", rendu: (d) => `<span class="pastille">${e(d.planification || "manuel")}</span>` },
        { titre: "Dernières exécutions", rendu: (d) => `<div class="puces">${d.executions.slice().reverse().map((r) => `<span class="puce ${e(r.etat)}" title="${e(r.etat)} · ${e(heureFr(r.debut))}"></span>`).join("") || '<span class="texte-2">aucune</span>'}</div>` },
        { titre: "Dernière", rendu: (d) => { const r = d.executions[0]; if (!r) return "—"; const n = { success: ["ok", "Succès"], failed: ["critique", "Échec"], running: ["attention", "En cours"], queued: ["attention", "En attente"] }[r.etat] || ["neutre", r.etat]; return `${statut(...n)} <span class="texte-2">${e(heureFr(r.debut))}</span>`; } },
        { titre: "Prochaine", rendu: (d) => (d.en_pause ? "—" : e(heureFr(d.prochaine))) }], a.dags);
    }).catch((err) => { zone("c-dags").innerHTML = erreur(err); });
    chargerServices();
    chargerDags();
    repeter(chargerServices, 30000);
    if (!surCeMac) {
      zone("c-outils").innerHTML = '<p class="texte-2" style="margin:0">Les outils d\'administration (Airflow, MinIO, Grafana, MLflow, Superset…) ne sont accessibles que depuis le Mac qui héberge la plateforme. Ce portail est en lecture seule.</p>';
      return;
    }
    const l = await api("/api/liens").catch(() => ({}));
    const outils = [["superset", "Superset", "Dashboard métier « Suivi des retards vols »"], ["airflow", "Airflow", "Orchestration des pipelines"],
      ["grafana", "Grafana", "Supervision du flux temps réel"], ["mlflow", "MLflow", "Expériences et registre des modèles"],
      ["minio", "MinIO", "Lakehouse : Bronze, Silver, Gold"], ["prometheus", "Prometheus", "Cibles et métriques"], ["spark", "Spark UI", "Job de streaming OpenSky"]];
    zone("c-outils").innerHTML = `<div class="outils-liens">${outils.filter(([k]) => l[k]).map(([k, n, d]) => `<a href="${e(l[k])}" target="_blank" rel="noopener"><b>${n}</b><small>${d}</small><span>${e(l[k].replace(/^https?:\/\//, ""))} ↗</span></a>`).join("")}</div>` +
      '<p class="texte-2" style="margin:12px 0 0">Les identifiants de chaque outil sont dans le fichier .env du projet.</p>';
  }

  // =====================================================================  ROUTEUR
  const ROUTES = { "/vue": vue, "/retards": retards, "/predictions": predictions, "/modele": modele, "/temps-reel": tempsReel, "/suivi": suiviPage, "/arrivees": arriveesPage, "/plateforme": plateforme };
  const PAGES_RESERVEES = ["/modele", "/plateforme"];   // absentes de la session analyste
  function naviguer() {
    if (!lireJeton()) return;   // déconnecté : la page de connexion est affichée
    minuteries.forEach(clearInterval);
    minuteries = [];
    G.cacherBulle();
    const chemin = location.hash.replace(/^#/, "") || "/vue";
    const vueCourante = ROUTES[chemin] ? chemin : "/vue";
    document.querySelectorAll(".nav a").forEach((a) => {
      if (a.getAttribute("href") === `#${vueCourante}`) a.setAttribute("aria-current", "page");
      else a.removeAttribute("aria-current");
    });
    const lien = document.querySelector(`.nav a[href="#${vueCourante}"]`);
    const nomPage = lien.textContent.trim();
    document.title = `SkyPulse — ${nomPage}`;
    document.getElementById("fil-section").textContent = lien.dataset.section || "";
    document.getElementById("fil-page").textContent = nomPage;
    document.getElementById("maj").textContent = "";
    fermerNav();
    fermerTiroir();
    ROUTES[vueCourante]().catch((err) => { page.innerHTML = erreur(err); });
    page.focus({ preventScroll: true });
    scrollTo(0, 0);
  }
  addEventListener("hashchange", naviguer);

  // Bandeau d'alertes : toutes les sources (Prometheus, Airflow, dérive, services), sur toutes les pages
  async function majAlertes() {
    const cible = document.getElementById("alertes");
    let d;
    try { d = await api("/api/alertes"); } catch (_) { return; }
    const l = d.alertes;
    const max = 3;
    cible.innerHTML = l.slice(0, max).map((a) => `<a class="alerte ${a.niveau}" href="${e(a.lien || "#/plateforme")}">${ICONES[a.niveau] || ICONES.attention}
        <span><b>${e(a.titre)}</b>${a.detail ? ` <span class="det">— ${e(a.detail)}</span>` : ""}</span>
        <span class="src">${a.niveau === "critique" ? "Critique" : "Attention"} · ${e(a.source)}${a.depuis ? ` · depuis ${e(heureFr(a.depuis))}` : ""}</span></a>`).join("") +
      (l.length > max ? `<a class="alerte" href="#/plateforme">${ICONES.attention}<span>${l.length - max} autre(s) alerte(s)</span></a>` : "");
  }

  // Thème : clair / sombre, mémorisé
  const btnTheme = document.getElementById("theme");
  const majBouton = () => {
    const sombre = document.documentElement.dataset.theme === "dark";
    btnTheme.setAttribute("aria-label", sombre ? "Passer au thème clair" : "Passer au thème sombre");
    btnTheme.title = sombre ? "Thème clair" : "Thème sombre";
  };
  function basculerTheme() {
    const t = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = t;
    try { localStorage.setItem("skypulse-theme", t); } catch (_) { /* stockage indisponible */ }
    majBouton();
    naviguer(); // redessine avec les couleurs du thème
  }
  btnTheme.addEventListener("click", basculerTheme);
  majBouton();

  // Lien d'évitement : donne le focus au contenu sans toucher au routeur (#page n'est pas une route)
  document.querySelector(".lien-evitement").addEventListener("click", (ev) => { ev.preventDefault(); page.focus(); });

  // ---------- menu mobile (tiroir)
  const voile = document.getElementById("voile-nav");
  const btnMenu = document.getElementById("ouvrir-nav");
  function ouvrirNav() {
    document.body.classList.add("nav-ouverte");
    voile.hidden = false;
    btnMenu.setAttribute("aria-expanded", "true");
    document.querySelector(".nav a")?.focus();
  }
  function fermerNav() {
    if (!document.body.classList.contains("nav-ouverte")) return;
    document.body.classList.remove("nav-ouverte");
    voile.hidden = true;
    btnMenu.setAttribute("aria-expanded", "false");
  }
  btnMenu.addEventListener("click", () => (document.body.classList.contains("nav-ouverte") ? fermerNav() : ouvrirNav()));
  voile.addEventListener("click", fermerNav);

  // ---------- indicateur « en direct » de la barre supérieure (flux OpenSky)
  async function majDirect() {
    const d = document.getElementById("direct");
    let t;
    try { t = await api("/api/temps-reel?heures=1"); } catch (_) { d.className = "direct inconnu"; d.querySelector("span").textContent = "Flux inconnu"; return; }
    const frais = t.age_tour_s != null && t.age_tour_s < 300;
    d.className = `direct ${frais ? "actif" : "coupe"}`;
    d.title = `Dernier relevé OpenSky il y a ${duree(t.age_tour_s)}`;
    d.querySelector("span").innerHTML = frais ? `En direct · <b>${nombre(t.avions)}</b> avions` : `Flux interrompu · ${e(duree(t.age_tour_s))}`;
  }

  // ---------- palette de recherche (Ctrl K / ⌘ K / « / ») : pages, actions, vol par indicatif
  const palette = document.getElementById("palette");
  const champPalette = document.getElementById("palette-champ");
  const listePalette = document.getElementById("palette-liste");
  let choixPalette = [], indexPalette = 0, dernierFocus = null;
  const ICONE_VOL = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M2 16l20-8-6 12-3-5-5 3 1-4z"/></svg>';
  const ICONE_THEME = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M21 12.8A9 9 0 1 1 11.2 3 7 7 0 0 0 21 12.8z"/></svg>';
  const ICONE_SORTIE = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4M16 17l5-5-5-5M21 12H9"/></svg>';
  const sansAccent = (s) => s.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase();

  function calculerChoix(q) {
    const nq = sansAccent(q.trim());
    const pages = [...document.querySelectorAll('.nav a[href^="#"]')].map((a) => ({
      groupe: "Pages", titre: a.textContent.trim(), detail: a.dataset.section, icone: a.querySelector("svg").outerHTML,
      faire: () => { location.hash = a.getAttribute("href"); },
    }));
    const actions = [
      { groupe: "Actions", titre: document.documentElement.dataset.theme === "dark" ? "Passer au thème clair" : "Passer au thème sombre", icone: ICONE_THEME, faire: basculerTheme },
      { groupe: "Actions", titre: "Se déconnecter", icone: ICONE_SORTIE, faire: deconnecter },
    ];
    const l = [...pages, ...actions].filter((c) => !nq || sansAccent(`${c.titre} ${c.detail || ""}`).includes(nq));
    // Un texte qui ressemble à un indicatif (lettres + chiffres) propose aussi de chercher l'avion sur la carte
    if (/^[a-z]{2,3}\d{0,4}[a-z]?$/i.test(q.trim())) {
      const code = q.trim().toUpperCase();
      l.unshift({ groupe: "Vols en direct", titre: `Chercher ${code} sur la carte`, detail: "Suivi des avions", icone: ICONE_VOL,
        faire: () => {
          etatSuivi.recherche = code; etatSuivi.compagnie = "";
          const champ = document.getElementById("s-rech");
          // Déjà sur la carte : on remplit la recherche sans recharger la page (pas de seconde carte en parallèle)
          if (location.hash === "#/suivi" && champ) {
            champ.value = code;
            champ.dispatchEvent(new Event("input"));
            const cie = document.getElementById("s-cie");
            if (cie && cie.value) { cie.value = ""; cie.dispatchEvent(new Event("change")); }
          } else location.hash = "#/suivi";
        } });
    }
    return l;
  }
  function rendrePalette() {
    choixPalette = calculerChoix(champPalette.value);
    indexPalette = Math.min(indexPalette, Math.max(0, choixPalette.length - 1));
    let groupe = "";
    listePalette.innerHTML = choixPalette.map((c, i) => {
      const tete = c.groupe !== groupe ? `<li class="groupe" role="presentation">${e((groupe = c.groupe))}</li>` : "";
      return `${tete}<li role="option" id="pal-${i}" data-i="${i}" aria-selected="${i === indexPalette}">${c.icone}<span>${e(c.titre)}</span>${c.detail ? `<span class="d">${e(c.detail)}</span>` : ""}</li>`;
    }).join("") || '<li class="rien" role="presentation">Aucun résultat. Essayez un nom de page ou un indicatif (ex. UAL1579).</li>';
    champPalette.setAttribute("aria-activedescendant", choixPalette.length ? `pal-${indexPalette}` : "");
    document.getElementById(`pal-${indexPalette}`)?.scrollIntoView({ block: "nearest" });
  }
  function ouvrirPalette() {
    if (!lireJeton() || !palette.hidden) return;
    dernierFocus = document.activeElement;
    palette.hidden = false;
    champPalette.value = "";
    indexPalette = 0;
    rendrePalette();
    champPalette.focus();
  }
  function fermerPalette() {
    if (palette.hidden) return;
    palette.hidden = true;
    dernierFocus?.focus?.();
  }
  function executerPalette(i) {
    const c = choixPalette[i];
    if (!c) return;
    fermerPalette();
    c.faire();
  }
  document.getElementById("ouvrir-palette").addEventListener("click", ouvrirPalette);
  palette.addEventListener("click", (ev) => {
    if (ev.target.closest("[data-fermer]")) return fermerPalette();
    const o = ev.target.closest('[role="option"]');
    if (o) executerPalette(+o.dataset.i);
  });
  listePalette.addEventListener("mousemove", (ev) => {
    const o = ev.target.closest('[role="option"]');
    if (o && +o.dataset.i !== indexPalette) { indexPalette = +o.dataset.i; rendrePalette(); }
  });
  champPalette.addEventListener("input", () => { indexPalette = 0; rendrePalette(); });
  champPalette.addEventListener("keydown", (ev) => {
    if (ev.key === "ArrowDown") { ev.preventDefault(); indexPalette = (indexPalette + 1) % Math.max(1, choixPalette.length); rendrePalette(); }
    else if (ev.key === "ArrowUp") { ev.preventDefault(); indexPalette = (indexPalette - 1 + choixPalette.length) % Math.max(1, choixPalette.length); rendrePalette(); }
    else if (ev.key === "Enter") { ev.preventDefault(); executerPalette(indexPalette); }
    else if (ev.key === "Tab") ev.preventDefault();   // le focus reste dans la boîte de dialogue
  });
  addEventListener("keydown", (ev) => {
    const saisie = /^(INPUT|TEXTAREA|SELECT)$/.test(document.activeElement?.tagName || "");
    if ((ev.ctrlKey || ev.metaKey) && ev.key.toLowerCase() === "k") { ev.preventDefault(); palette.hidden ? ouvrirPalette() : fermerPalette(); }
    else if (ev.key === "/" && !saisie && palette.hidden) { ev.preventDefault(); ouvrirPalette(); }
    else if (ev.key === "Escape") { fermerPalette(); fermerNav(); }
  });

  // Page de connexion
  function initConnexion() {
    const form = document.getElementById("form-connexion");
    const champLogin = document.getElementById("champ-login");
    const champMdp = document.getElementById("champ-mdp");
    const boite = document.getElementById("erreur-connexion");
    const bouton = document.getElementById("bouton-connexion");
    const voir = document.getElementById("voir-mdp");
    const texteBouton = bouton.querySelector("span");
    const verr = document.getElementById("maj-verr");
    const montrer = (msg) => {
      boite.hidden = true;
      boite.textContent = msg;
      if (msg) requestAnimationFrame(() => { boite.hidden = false; });   // rejoue la secousse à chaque erreur
    };
    voir.addEventListener("click", () => {
      const visible = champMdp.type === "text";
      champMdp.type = visible ? "password" : "text";
      voir.setAttribute("aria-label", visible ? "Afficher le mot de passe" : "Masquer le mot de passe");
      voir.setAttribute("aria-pressed", String(!visible));
      champMdp.focus();
    });
    // Avertissement « majuscules verrouillées », cause fréquente d'échec
    const majVerr = (ev) => { if (ev.getModifierState) verr.hidden = !ev.getModifierState("CapsLock"); };
    champMdp.addEventListener("keydown", majVerr);
    champMdp.addEventListener("keyup", majVerr);
    champMdp.addEventListener("blur", () => { verr.hidden = true; });
    animerCiel();
    form.addEventListener("submit", async (ev) => {
      ev.preventDefault();
      if (!champLogin.value.trim() || !champMdp.value) { montrer("Saisissez votre identifiant et votre mot de passe."); return; }
      montrer("");
      bouton.disabled = true;
      texteBouton.textContent = "Connexion…";
      try {
        const r = await fetch("/api/connexion", {
          method: "POST", headers: { "Content-Type": "application/json", Accept: "application/json" },
          body: JSON.stringify({ login: champLogin.value.trim(), mot_de_passe: champMdp.value }),
        });
        const d = await r.json().catch(() => ({}));
        if (!r.ok) throw new Error(typeof d.detail === "string" ? d.detail : "Connexion impossible.");
        sessionStorage.setItem(CLE_JETON, d.jeton);
        location.hash = "#/vue";
        location.reload();
      } catch (err) {
        montrer(err instanceof TypeError ? "Le serveur ne répond pas." : err.message);
        champMdp.value = "";
        champMdp.focus();
        bouton.disabled = false;
        texteBouton.textContent = "Se connecter";
      }
    });
    champLogin.focus();
  }

  // Fond animé de la page de connexion : les grands aéroports américains et des vols qui les relient.
  // Canvas 2D, arrêté dès que la page est quittée ; image fixe si l'utilisateur limite les animations.
  function animerCiel() {
    const toile = document.getElementById("ciel");
    if (!toile || !toile.getContext) return;
    const ctx = toile.getContext("2d");
    const AEROPORTS = [["ATL", 33.64, -84.43], ["LAX", 33.94, -118.41], ["ORD", 41.97, -87.91], ["DFW", 32.9, -97.04], ["DEN", 39.86, -104.67],
      ["JFK", 40.64, -73.78], ["SFO", 37.62, -122.38], ["SEA", 47.45, -122.31], ["LAS", 36.08, -115.15], ["MCO", 28.43, -81.31],
      ["MIA", 25.79, -80.29], ["CLT", 35.21, -80.94], ["PHX", 33.43, -112.01], ["IAH", 29.99, -95.34], ["BOS", 42.36, -71.01],
      ["MSP", 44.88, -93.22], ["DTW", 42.21, -83.35], ["PHL", 39.87, -75.24], ["SLC", 40.79, -111.98], ["SAN", 32.73, -117.19],
      ["PDX", 45.59, -122.6], ["STL", 38.75, -90.37], ["MSY", 29.99, -90.26], ["AUS", 30.2, -97.67], ["BNA", 36.12, -86.68],
      ["DCA", 38.85, -77.04], ["TPA", 27.98, -82.53], ["MCI", 39.3, -94.71], ["ABQ", 35.04, -106.61], ["BOI", 43.56, -116.22]];
    const PRINCIPAUX = new Set(["ATL", "LAX", "ORD", "DFW", "DEN", "JFK", "SFO", "SEA", "MIA"]);
    let L = 0, H = 0, ratio = 1, pts = [], vols = [], arret = false;
    const projeter = () => {
      // Projection simple (équirectangulaire corrigée à 38° N), cadrée dans le haut du panneau, au-dessus du texte
      const kx = Math.cos((38 * Math.PI) / 180);
      const xs = AEROPORTS.map((a) => a[2] * kx), ys = AEROPORTS.map((a) => -a[1]);
      const [x0, x1, y0, y1] = [Math.min(...xs), Math.max(...xs), Math.min(...ys), Math.max(...ys)];
      const texte = document.querySelector(".connexion-accroche");
      const hautTexte = texte ? texte.getBoundingClientRect().top - toile.getBoundingClientRect().top : H * 0.55;
      const zoneL = L * 0.84, zoneH = Math.max(120, hautTexte - H * 0.13 - 36);
      const k = Math.min(zoneL / (x1 - x0), zoneH / (y1 - y0));
      const ox = L * 0.08 + (zoneL - (x1 - x0) * k) / 2, oy = H * 0.13 + (zoneH - (y1 - y0) * k) / 2;
      pts = AEROPORTS.map((a, i) => ({ code: a[0], x: ox + (xs[i] - x0) * k, y: oy + (ys[i] - y0) * k }));
    };
    const taille = () => {
      const r = toile.getBoundingClientRect();
      ratio = Math.min(2, devicePixelRatio || 1);
      L = r.width; H = r.height;
      toile.width = Math.round(L * ratio); toile.height = Math.round(H * ratio);
      ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
      projeter();
    };
    const nouveauVol = () => {
      const a = pts[(Math.random() * pts.length) | 0];
      let b = a;
      while (b === a || Math.hypot(b.x - a.x, b.y - a.y) < L * 0.12) b = pts[(Math.random() * pts.length) | 0];
      const dx = b.x - a.x, dy = b.y - a.y, dist = Math.hypot(dx, dy);
      // Point de contrôle décalé perpendiculairement : arc de grand cercle stylisé
      const c = { x: (a.x + b.x) / 2 - (dy / dist) * dist * 0.22, y: (a.y + b.y) / 2 + (dx / dist) * dist * 0.22 };
      return { a, b, c, t: 0, v: 0.0018 + Math.random() * 0.0022, chaud: Math.random() < 0.18 };
    };
    const surArc = (v, t) => {
      const u = 1 - t;
      return { x: u * u * v.a.x + 2 * u * t * v.c.x + t * t * v.b.x, y: u * u * v.a.y + 2 * u * t * v.c.y + t * t * v.b.y };
    };
    const dessiner = () => {
      ctx.clearRect(0, 0, L, H);
      // aéroports
      pts.forEach((p) => {
        const grand = PRINCIPAUX.has(p.code);
        ctx.fillStyle = grand ? "rgba(140,178,255,0.9)" : "rgba(140,178,255,0.45)";
        ctx.beginPath(); ctx.arc(p.x, p.y, grand ? 2.4 : 1.6, 0, Math.PI * 2); ctx.fill();
        if (grand) {
          ctx.fillStyle = "rgba(170,190,225,0.55)";
          ctx.font = "500 10px 'Geist Mono', ui-monospace, monospace";
          ctx.fillText(p.code, p.x + 6, p.y + 3.5);
        }
      });
      // vols : arc complet très discret, puis traînée lumineuse derrière l'avion
      vols.forEach((v) => {
        const fondu = Math.min(1, v.t * 6, (1 - v.t) * 6);
        ctx.strokeStyle = `rgba(107,155,255,${0.1 * fondu})`;
        ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(v.a.x, v.a.y); ctx.quadraticCurveTo(v.c.x, v.c.y, v.b.x, v.b.y); ctx.stroke();
        const queue = Math.max(0, v.t - 0.16), N = 14;
        for (let i = 0; i < N; i++) {
          const t1 = queue + ((v.t - queue) * i) / N, t2 = queue + ((v.t - queue) * (i + 1)) / N;
          const p1 = surArc(v, t1), p2 = surArc(v, t2);
          ctx.strokeStyle = v.chaud ? `rgba(242,138,71,${(0.85 * (i + 1) / N) * fondu})` : `rgba(140,178,255,${(0.85 * (i + 1) / N) * fondu})`;
          ctx.lineWidth = 1.6;
          ctx.beginPath(); ctx.moveTo(p1.x, p1.y); ctx.lineTo(p2.x, p2.y); ctx.stroke();
        }
        const p = surArc(v, v.t);
        ctx.fillStyle = v.chaud ? `rgba(255,190,150,${fondu})` : `rgba(225,235,255,${fondu})`;
        ctx.beginPath(); ctx.arc(p.x, p.y, 2, 0, Math.PI * 2); ctx.fill();
      });
    };
    const boucle = () => {
      if (arret || !document.body.classList.contains("non-connecte")) return;
      vols.forEach((v) => { v.t += v.v; });
      vols = vols.filter((v) => v.t < 1);
      while (vols.length < 16) vols.push(nouveauVol());
      dessiner();
      requestAnimationFrame(boucle);
    };
    taille();
    addEventListener("resize", () => { taille(); if (mouvementReduit()) dessiner(); });
    document.addEventListener("visibilitychange", () => {
      if (document.hidden) arret = true;
      else if (arret && !mouvementReduit()) { arret = false; requestAnimationFrame(boucle); }
    });
    if (mouvementReduit()) {
      vols = Array.from({ length: 14 }, () => Object.assign(nouveauVol(), { t: 0.35 + Math.random() * 0.5 }));
      dessiner();
    } else {
      vols = Array.from({ length: 16 }, () => Object.assign(nouveauVol(), { t: Math.random() * 0.9 }));
      requestAnimationFrame(boucle);
    }
  }

  // Démarrage : sans jeton on affiche la connexion ; avec, on lit le profil puis on affiche le portail
  async function demarrer() {
    if (!lireJeton()) { initConnexion(); return; }
    let moi;
    try { moi = await api("/api/moi"); } catch (_) { return; }   // 401 : api() renvoie déjà vers la connexion
    ANALYSTE = moi.profil === "analyste";
    if (ANALYSTE) {
      PAGES_RESERVEES.forEach((r) => { delete ROUTES[r]; document.querySelector(`.nav a[href="#${r}"]`)?.remove(); });
      document.body.classList.add("analyste");
    } else {
      majAlertes();
      setInterval(majAlertes, 30000);
    }
    // Carte utilisateur en pied de menu : initiale, identifiant, profil, déconnexion
    document.getElementById("nav-pied").innerHTML = `<div class="utilisateur">
        <span class="avatar" aria-hidden="true">${e(moi.login.slice(0, 1))}</span>
        <span class="qui"><b>${e(moi.login)}</b><small>${ANALYSTE ? "Analyste" : "Administrateur"}</small></span>
        <button type="button" id="deconnexion" aria-label="Se déconnecter" title="Se déconnecter">${ICONE_SORTIE}</button>
      </div>`;
    document.getElementById("deconnexion").addEventListener("click", deconnecter);
    majDirect();
    setInterval(majDirect, 30000);
    naviguer();
  }
  demarrer();
})();
