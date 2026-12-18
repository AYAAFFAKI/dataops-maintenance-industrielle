/* Page « Lancer » : formulaire des cinq modes et suivi en direct des cartes d'étapes. */
"use strict";

document.addEventListener("DOMContentLoaded", () => {
    const formulaire = document.getElementById("formulaire-lancer");
    const selecteurMode = document.getElementById("mode");
    const boutonLancer = document.getElementById("bouton-lancer");
    const erreurLancement = document.getElementById("erreur-lancement");
    const zoneCartes = document.getElementById("pipeline-cartes");
    const zoneQuarantaine = document.getElementById("zone-quarantaine");
    const cartesQuarantaine = document.getElementById("cartes-quarantaine");
    const libelleRun = document.getElementById("libelle-run");
    const badgeRun = document.getElementById("badge-run");
    const dureeRun = document.getElementById("duree-run");

    const INTERVALLE_SUIVI_MS = 1500;
    const STATUTS_TERMINAUX = ["succes", "echec", "succes_hors_sla"];
    let minuteur = null;
    let runCourant = null;

    /* ---------- Champs conditionnels selon le mode ---------- */

    function modeChoisi() {
        return selecteurMode.value;
    }

    function rafraichirChampsMode() {
        const mode = modeChoisi();
        for (const fieldset of document.querySelectorAll(".formulaire-lancement fieldset")) {
            fieldset.hidden = fieldset.id !== "parametres-" + mode;
        }
    }

    selecteurMode.addEventListener("change", rafraichirChampsMode);
    rafraichirChampsMode();

    function collecterParametres() {
        const mode = modeChoisi();
        const parametres = {};
        if (mode === "backfill_dates") {
            const debut = document.getElementById("date_debut").value;
            const fin = document.getElementById("date_fin").value;
            if (!debut || !fin) {
                throw new Error("Les dates de début et de fin sont obligatoires.");
            }
            parametres.date_debut = debut;
            parametres.date_fin = fin;
        } else if (mode === "reprocess_categorie") {
            const categorie = document.getElementById("categorie").value;
            if (!categorie) {
                throw new Error("Choisissez une catégorie de la quarantaine.");
            }
            parametres.categorie = categorie;
        } else if (mode === "reprocess_fichier") {
            const nom = document.getElementById("nom_fichier").value.trim();
            const sha = document.getElementById("sha256").value.trim();
            if (!nom && !sha) {
                throw new Error("Indiquez un nom de fichier ou une empreinte SHA-256.");
            }
            if (nom) {
                parametres.nom_fichier = nom;
            }
            if (sha) {
                parametres.sha256 = sha;
            }
        }
        return parametres;
    }

    /* ---------- Rendu des cartes d'étapes ---------- */

    function infobulleEtape(etape) {
        const lignes = [
            "Début : " + formaterDate(etape.date_debut),
            "Durée : " + formaterDuree(etape.duree_s),
            "Tentatives : " + (etape.tentative || 0) + "/" + (etape.max_tentatives || 0),
        ];
        if (etape.message_erreur) {
            lignes.push("Erreur : " + etape.message_erreur);
        }
        return lignes.join("\n");
    }

    function texteEtatEtape(etape) {
        if (etape.statut === "reessai") {
            return "Réessai — tentative " + etape.tentative + "/" + etape.max_tentatives;
        }
        if (etape.statut === "en_cours" && etape.tentative > 1) {
            return "En cours — tentative " + etape.tentative + "/" + etape.max_tentatives;
        }
        return libelleEtat(etape.statut);
    }

    function creerCarteEtape(etape) {
        const carte = document.createElement("article");
        carte.className = "carte-etape etape-" + etape.statut;
        carte.title = infobulleEtape(etape);

        const titre = document.createElement("h3");
        titre.textContent = etape.nom_etape;
        carte.appendChild(titre);

        const etat = document.createElement("p");
        etat.className = "etat-etape";
        etat.textContent = iconeEtat(etape.statut) + " " + texteEtatEtape(etape);
        carte.appendChild(etat);

        const details = document.createElement("dl");
        const lignes = [
            ["Durée", formaterDuree(etape.duree_s)],
            ["Lignes", etape.lignes_traitees === null || etape.lignes_traitees === undefined ? "—" : String(etape.lignes_traitees)],
        ];
        for (const [nom, valeur] of lignes) {
            const dt = document.createElement("dt");
            dt.textContent = nom;
            const dd = document.createElement("dd");
            dd.textContent = valeur;
            details.appendChild(dt);
            details.appendChild(dd);
        }
        carte.appendChild(details);
        return carte;
    }

    function creerCarteQuarantaine(quarantaine) {
        const carte = document.createElement("article");
        carte.className = "carte-etape etape-quarantaine";
        const noms = quarantaine.fichiers
            .map((f) => f.nom_fichier + (f.categorie ? " (" + f.categorie + ")" : ""))
            .join(", ");
        carte.title = "Fichiers rejetés : " + noms;

        const titre = document.createElement("h3");
        titre.textContent = "Quarantaine";
        carte.appendChild(titre);

        const etat = document.createElement("p");
        etat.className = "etat-etape";
        etat.textContent = iconeEtat("quarantaine") + " " + quarantaine.nb + " fichier(s) rejeté(s)";
        carte.appendChild(etat);

        const details = document.createElement("dl");
        const dt = document.createElement("dt");
        dt.textContent = "Fichiers";
        const dd = document.createElement("dd");
        dd.textContent = quarantaine.fichiers.map((f) => f.nom_fichier).join(", ") || "—";
        details.appendChild(dt);
        details.appendChild(dd);
        carte.appendChild(details);
        return carte;
    }

    function afficherRun(donnees) {
        const run = donnees.run;
        libelleRun.textContent = run.type_execution + " — " + run.run_id;
        badgeRun.textContent = "";
        badgeRun.appendChild(creerBadge(run.statut));
        dureeRun.textContent = formaterDuree(run.duree_s);

        zoneCartes.textContent = "";
        const etapes = donnees.etapes || [];
        if (!etapes.length) {
            const vide = document.createElement("div");
            vide.className = "etat-vide";
            vide.textContent = "Ce run ne comporte aucune étape enregistrée.";
            zoneCartes.appendChild(vide);
        }
        etapes.forEach((etape, index) => {
            if (index > 0) {
                const fleche = document.createElement("span");
                fleche.className = "fleche-etape";
                fleche.textContent = "→";
                fleche.setAttribute("aria-hidden", "true");
                zoneCartes.appendChild(fleche);
            }
            zoneCartes.appendChild(creerCarteEtape(etape));
        });

        if (donnees.quarantaine && donnees.quarantaine.nb > 0) {
            zoneQuarantaine.hidden = false;
            cartesQuarantaine.textContent = "";
            cartesQuarantaine.appendChild(creerCarteQuarantaine(donnees.quarantaine));
        } else {
            zoneQuarantaine.hidden = true;
        }
    }

    /* ---------- Suivi en direct ---------- */

    function arreterSuivi() {
        if (minuteur !== null) {
            clearInterval(minuteur);
            minuteur = null;
        }
        boutonLancer.disabled = false;
    }

    async function suivreRun(runId) {
        try {
            const donnees = await recupererJSON("/api/runs/" + encodeURIComponent(runId));
            afficherRun(donnees);
            if (!donnees.actif || STATUTS_TERMINAUX.includes(donnees.run.statut)) {
                arreterSuivi();
            }
        } catch (erreur) {
            erreurLancement.hidden = false;
            erreurLancement.textContent = "Suivi impossible : " + erreur.message;
            arreterSuivi();
        }
    }

    function demarrerSuivi(runId) {
        runCourant = runId;
        boutonLancer.disabled = true;
        erreurLancement.hidden = true;
        suivreRun(runId);
        if (minuteur !== null) {
            clearInterval(minuteur);
        }
        minuteur = setInterval(() => suivreRun(runCourant), INTERVALLE_SUIVI_MS);
    }

    /* ---------- Lancement ---------- */

    formulaire.addEventListener("submit", async (evenement) => {
        evenement.preventDefault();
        erreurLancement.hidden = true;
        let parametres;
        try {
            parametres = collecterParametres();
        } catch (erreur) {
            erreurLancement.hidden = false;
            erreurLancement.textContent = erreur.message;
            return;
        }
        boutonLancer.disabled = true;
        try {
            const reponse = await posterJSON("/api/runs", { mode: modeChoisi(), parametres });
            demarrerSuivi(reponse.run_id);
        } catch (erreur) {
            boutonLancer.disabled = false;
            erreurLancement.hidden = false;
            erreurLancement.textContent = erreur.message;
        }
    });

    /* ---------- Reprise du suivi si un run est déjà actif ---------- */

    (async () => {
        try {
            const donnees = await recupererJSON("/api/runs?limite=1");
            if (donnees.run_actif) {
                demarrerSuivi(donnees.run_actif);
            }
        } catch (erreur) {
            /* L'absence de suivi initial n'empêche pas l'utilisation de la page. */
        }
    })();
});
