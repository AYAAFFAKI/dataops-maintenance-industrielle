/* Fonctions partagées de l'interface Maintenance Prédictive. */
"use strict";

/** Récupère du JSON avec gestion d'erreur homogène. */
async function recupererJSON(url, options) {
    const reponse = await fetch(url, options);
    let donnees = null;
    try {
        donnees = await reponse.json();
    } catch (erreur) {
        donnees = null;
    }
    if (!reponse.ok) {
        const message = donnees && donnees.erreur ? donnees.erreur : "Erreur HTTP " + reponse.status;
        const exception = new Error(message);
        exception.statut = reponse.status;
        throw exception;
    }
    return donnees;
}

/** Envoie un objet JSON en POST et retourne la réponse décodée. */
function posterJSON(url, objet) {
    return recupererJSON(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(objet),
    });
}

const LIBELLES_ETATS = {
    en_attente: "En attente",
    en_cours: "En cours",
    reussie: "Réussie",
    echouee: "Échouée",
    reessai: "Réessai",
    ignoree: "Ignorée",
    quarantaine: "Quarantaine",
    succes: "Succès",
    echec: "Échec",
    succes_hors_sla: "Succès hors SLA",
    erreur: "Erreur",
    info: "Info",
    "alerte machine": "Alerte machine",
};

const ICONES_ETATS = {
    en_attente: "○",
    en_cours: "●",
    reussie: "✓",
    echouee: "✗",
    reessai: "↻",
    ignoree: "⊘",
    quarantaine: "◆",
    succes: "✓",
    echec: "✗",
    succes_hors_sla: "⚠",
};

function libelleEtat(etat) {
    return LIBELLES_ETATS[etat] || etat || "inconnu";
}

function iconeEtat(etat) {
    return ICONES_ETATS[etat] || "•";
}

/** Construit un badge d'état coloré : la couleur n'est jamais seule, le texte est présent. */
function creerBadge(statut) {
    const badge = document.createElement("span");
    badge.className = "badge badge-" + String(statut || "inconnu").replace(/[^a-zA-Z0-9_]/g, "_");
    badge.textContent = libelleEtat(statut);
    return badge;
}

/** Formate une durée en secondes de façon lisible. */
function formaterDuree(secondes) {
    if (secondes === null || secondes === undefined || isNaN(secondes)) {
        return "—";
    }
    const valeur = Number(secondes);
    if (valeur < 60) {
        return valeur.toFixed(1) + " s";
    }
    const minutes = Math.floor(valeur / 60);
    const reste = Math.round(valeur % 60);
    return minutes + " min " + reste + " s";
}

/** Formate une date ISO ou SQL en texte français court. */
function formaterDate(texte) {
    if (!texte) {
        return "—";
    }
    const date = new Date(String(texte).replace(" ", "T"));
    if (isNaN(date.getTime())) {
        return String(texte);
    }
    return date.toLocaleString("fr-FR", { dateStyle: "short", timeStyle: "medium" });
}

/** Met à jour le badge de notifications non lues du menu latéral. */
function mettreAJourBadgeMenu(nonLues) {
    const badge = document.getElementById("badge-non-lues");
    if (!badge) {
        return;
    }
    badge.textContent = String(nonLues);
    badge.hidden = !nonLues;
}
