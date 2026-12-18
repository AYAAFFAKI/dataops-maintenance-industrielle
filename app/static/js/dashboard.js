/* Page « Dashboard » : six graphiques Chart.js avec infobulles au survol. */
"use strict";

document.addEventListener("DOMContentLoaded", () => {
    const grille = document.getElementById("grille-graphiques");

    /* Couleurs identiques aux états des cartes, badges et notifications. */
    const COULEURS = {
        primaire: "#2f6f9f",
        donnees: "#1fa3a3",
        ok: "#3aa655",
        attention: "#f5a623",
        erreur: "#d64545",
        quarantaine: "#7e57c2",
        gris: "#8a94a0",
    };

    const COULEURS_STATUTS = {
        succes: COULEURS.ok,
        succes_hors_sla: COULEURS.quarantaine,
        echec: COULEURS.erreur,
        en_cours: COULEURS.primaire,
    };

    const PALETTE = [
        COULEURS.primaire,
        COULEURS.donnees,
        COULEURS.ok,
        COULEURS.attention,
        COULEURS.quarantaine,
        COULEURS.erreur,
        COULEURS.gris,
    ];

    function couleursStatuts(labels) {
        return labels.map((label) => COULEURS_STATUTS[label] || COULEURS.gris);
    }

    function optionsInfobulles() {
        /* Infobulle au survol : nom et valeur. */
        return {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { position: "bottom" },
                tooltip: {
                    enabled: true,
                    callbacks: {
                        label: (contexte) => {
                            const nom = contexte.dataset.label || contexte.label || "";
                            const valeur = contexte.parsed.y !== undefined && contexte.parsed.y !== null
                                ? contexte.parsed.y
                                : contexte.parsed;
                            return nom + " : " + valeur;
                        },
                    },
                },
            },
        };
    }

    function creerCarte(titre) {
        const carte = document.createElement("section");
        carte.className = "carte carte-graphique";
        const entete = document.createElement("h3");
        entete.textContent = titre;
        carte.appendChild(entete);
        const conteneur = document.createElement("div");
        conteneur.className = "conteneur-canvas";
        const canvas = document.createElement("canvas");
        conteneur.appendChild(canvas);
        carte.appendChild(conteneur);
        return { carte, canvas, conteneur };
    }

    function afficherVide(conteneur, message) {
        conteneur.textContent = "";
        const vide = document.createElement("div");
        vide.className = "etat-vide";
        vide.textContent = message;
        conteneur.appendChild(vide);
    }

    function tracerGraphique(titre, type, donnees, options, estVide) {
        const { carte, canvas, conteneur } = creerCarte(titre);
        if (estVide) {
            afficherVide(conteneur, "Aucune donnée pour cet indicateur pour le moment.");
        } else {
            new Chart(canvas.getContext("2d"), { type, data: donnees, options });
        }
        return carte;
    }

    async function charger() {
        let donnees;
        try {
            donnees = await recupererJSON("/api/dashboard");
        } catch (erreur) {
            grille.textContent = "";
            afficherVide(grille, "Impossible de charger les indicateurs : " + erreur.message);
            return;
        }
        grille.textContent = "";

        /* 1. Exécutions par statut — requête de la carte Metabase 40. */
        const statuts = donnees.executions_par_statut;
        grille.appendChild(tracerGraphique(
            "Exécutions par statut",
            "doughnut",
            {
                labels: statuts.labels.map(libelleEtat),
                datasets: [{
                    label: "Exécutions",
                    data: statuts.valeurs,
                    backgroundColor: couleursStatuts(statuts.labels),
                }],
            },
            optionsInfobulles(),
            statuts.labels.length === 0
        ));

        /* 2. Lignes valides contre rejetées par jour — schéma réel de gold_qualite. */
        const lignes = donnees.lignes_par_jour;
        const optionsBarres = optionsInfobulles();
        optionsBarres.scales = { x: { stacked: false }, y: { beginAtZero: true } };
        grille.appendChild(tracerGraphique(
            "Lignes valides contre rejetées par jour",
            "bar",
            {
                labels: lignes.labels,
                datasets: [
                    { label: "Validées", data: lignes.valides, backgroundColor: COULEURS.ok },
                    { label: "Rejetées", data: lignes.rejetees, backgroundColor: COULEURS.erreur },
                ],
            },
            optionsBarres,
            lignes.labels.length === 0
        ));

        /* 3. Fichiers rejetés par catégorie — carte Metabase 52. */
        const categories = donnees.rejets_par_categorie;
        const optionsCategories = optionsInfobulles();
        optionsCategories.scales = { y: { beginAtZero: true } };
        optionsCategories.plugins.legend.display = false;
        grille.appendChild(tracerGraphique(
            "Fichiers rejetés par catégorie",
            "bar",
            {
                labels: categories.labels,
                datasets: [{
                    label: "Fichiers",
                    data: categories.valeurs,
                    backgroundColor: COULEURS.quarantaine,
                }],
            },
            optionsCategories,
            categories.labels.length === 0
        ));

        /* 4. Alertes par type de risque — carte Metabase 46. */
        const alertes = donnees.alertes_par_type;
        grille.appendChild(tracerGraphique(
            "Alertes actives par type de risque",
            "pie",
            {
                labels: alertes.labels,
                datasets: [{
                    label: "Alertes",
                    data: alertes.valeurs,
                    backgroundColor: PALETTE.slice(0, alertes.labels.length),
                }],
            },
            optionsInfobulles(),
            alertes.labels.length === 0
        ));

        /* 5. Santé par type de machine — carte Metabase 48 (gold_sante_par_type). */
        const sante = donnees.sante_par_type;
        const optionsSante = optionsInfobulles();
        optionsSante.scales = { x: { stacked: true }, y: { stacked: true, beginAtZero: true } };
        grille.appendChild(tracerGraphique(
            "Santé par type de machine",
            "bar",
            {
                labels: sante.labels,
                datasets: [
                    { label: "Relevés normaux", data: sante.normaux, backgroundColor: COULEURS.donnees },
                    { label: "Relevés à surveiller", data: sante.a_surveiller, backgroundColor: COULEURS.attention },
                ],
            },
            optionsSante,
            sante.labels.length === 0
        ));

        /* 6. Durée des runs — schéma réel de pipeline_runs. */
        const durees = donnees.duree_runs;
        const optionsDurees = optionsInfobulles();
        optionsDurees.scales = { y: { beginAtZero: true } };
        optionsDurees.plugins.legend.display = false;
        optionsDurees.plugins.tooltip.callbacks.label = (contexte) => {
            const index = contexte.dataIndex;
            const type = durees.types[index] || "";
            const statut = libelleEtat(durees.statuts[index] || "");
            return type + " (" + statut + ") : " + contexte.parsed.y + " s";
        };
        grille.appendChild(tracerGraphique(
            "Durée des runs (secondes)",
            "line",
            {
                labels: durees.labels,
                datasets: [{
                    label: "Durée",
                    data: durees.valeurs,
                    borderColor: COULEURS.primaire,
                    backgroundColor: COULEURS.primaire,
                    pointBackgroundColor: durees.statuts.map((s) => COULEURS_STATUTS[s] || COULEURS.gris),
                    tension: 0.2,
                }],
            },
            optionsDurees,
            durees.labels.length === 0
        ));
    }

    if (typeof Chart === "undefined") {
        grille.textContent = "";
        afficherVide(grille, "La bibliothèque Chart.js locale est introuvable dans static/vendor/.");
        return;
    }
    charger();
});
