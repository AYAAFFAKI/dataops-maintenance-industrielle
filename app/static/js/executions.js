/* Page « Exécutions » : tableau des runs, détail des étapes et logs au clic. */
"use strict";

document.addEventListener("DOMContentLoaded", () => {
    const corpsRuns = document.getElementById("corps-runs");
    const etatVide = document.getElementById("etat-vide-runs");
    const panneau = document.getElementById("panneau-detail");
    const detailRunId = document.getElementById("detail-run-id");
    const detailBadge = document.getElementById("detail-run-badge");
    const corpsEtapes = document.getElementById("corps-etapes");
    const titreLogs = document.getElementById("titre-logs");
    const logsEtape = document.getElementById("logs-etape");

    const LIBELLES_MODES = {
        complete: "Exécution complète",
        backfill_dates: "Recalcul Gold sur période",
        backfill_manquants: "Jours manquants",
        reprocess_categorie: "Retraitement catégorie",
        reprocess_fichier: "Retraitement fichier",
    };

    function libelleMode(mode) {
        return LIBELLES_MODES[mode] || mode || "manuel historique";
    }

    function libelleSla(run) {
        if (run.sla_respecte === 1) {
            return "Respecté";
        }
        if (run.sla_respecte === 0 || run.statut === "succes_hors_sla") {
            return "Dépassé";
        }
        return "—";
    }

    function cellule(texte, classe) {
        const td = document.createElement("td");
        td.textContent = texte;
        if (classe) {
            td.className = classe;
        }
        return td;
    }

    async function afficherLogs(runId, nomEtape) {
        titreLogs.hidden = false;
        logsEtape.hidden = false;
        logsEtape.textContent = "Chargement des logs…";
        try {
            const donnees = await recupererJSON(
                "/api/runs/" + encodeURIComponent(runId) + "/etapes/" + encodeURIComponent(nomEtape) + "/logs"
            );
            titreLogs.textContent = "Logs de l'étape " + nomEtape;
            if (!donnees.logs.length) {
                logsEtape.textContent = "Aucun log pour cette étape.";
                return;
            }
            logsEtape.textContent = "";
            for (const entree of donnees.logs) {
                const ligne = document.createElement("div");
                const ts = document.createElement("span");
                ts.className = "ts";
                ts.textContent = (entree.ts || "") + " ";
                ligne.appendChild(ts);
                const champs = Object.keys(entree)
                    .filter((cle) => !["ts", "tentative", "message"].includes(cle))
                    .map((cle) => cle + "=" + JSON.stringify(entree[cle]))
                    .join(" ");
                ligne.appendChild(document.createTextNode(
                    "[t" + (entree.tentative || 1) + "] " + (entree.message || "") + (champs ? " — " + champs : "")
                ));
                logsEtape.appendChild(ligne);
            }
        } catch (erreur) {
            logsEtape.textContent = "Impossible de lire les logs : " + erreur.message;
        }
    }

    async function afficherDetail(runId, ligneCliquee) {
        for (const ligne of corpsRuns.querySelectorAll("tr")) {
            ligne.classList.remove("ligne-selectionnee");
        }
        if (ligneCliquee) {
            ligneCliquee.classList.add("ligne-selectionnee");
        }
        panneau.hidden = false;
        titreLogs.hidden = true;
        logsEtape.hidden = true;
        corpsEtapes.textContent = "";
        detailRunId.textContent = runId;

        try {
            const donnees = await recupererJSON("/api/runs/" + encodeURIComponent(runId));
            detailBadge.textContent = "";
            detailBadge.appendChild(creerBadge(donnees.run.statut));
            for (const etape of donnees.etapes) {
                const tr = document.createElement("tr");
                tr.appendChild(cellule(etape.nom_etape));
                const tdEtat = document.createElement("td");
                tdEtat.textContent = iconeEtat(etape.statut) + " " + libelleEtat(etape.statut);
                tr.appendChild(tdEtat);
                tr.appendChild(cellule(formaterDate(etape.date_debut)));
                tr.appendChild(cellule(etape.duree_s === null ? "—" : Number(etape.duree_s).toFixed(2), "numerique"));
                tr.appendChild(cellule(etape.tentative + "/" + etape.max_tentatives, "numerique"));
                tr.appendChild(cellule(etape.lignes_traitees === null ? "—" : String(etape.lignes_traitees), "numerique"));
                tr.appendChild(cellule(etape.message_erreur || ""));
                const tdAction = document.createElement("td");
                const bouton = document.createElement("button");
                bouton.type = "button";
                bouton.className = "bouton-discret";
                bouton.textContent = "Logs";
                bouton.addEventListener("click", () => afficherLogs(runId, etape.nom_etape));
                tdAction.appendChild(bouton);
                tr.appendChild(tdAction);
                corpsEtapes.appendChild(tr);
            }
        } catch (erreur) {
            const tr = document.createElement("tr");
            const td = cellule("Impossible de charger le détail : " + erreur.message);
            td.colSpan = 8;
            tr.appendChild(td);
            corpsEtapes.appendChild(tr);
        }
    }

    async function chargerRuns() {
        try {
            const donnees = await recupererJSON("/api/runs");
            corpsRuns.textContent = "";
            etatVide.hidden = donnees.runs.length > 0;
            for (const run of donnees.runs) {
                const tr = document.createElement("tr");
                tr.className = "ligne-cliquable";
                tr.tabIndex = 0;
                tr.appendChild(cellule(formaterDate(run.date_debut)));
                tr.appendChild(cellule(libelleMode(run.type_execution)));
                tr.appendChild(cellule(run.utilisateur || "—"));
                const tdStatut = document.createElement("td");
                tdStatut.appendChild(creerBadge(run.statut));
                tr.appendChild(tdStatut);
                tr.appendChild(cellule(run.duree_s === null ? "—" : Number(run.duree_s).toFixed(2), "numerique"));
                tr.appendChild(cellule(libelleSla(run)));
                tr.addEventListener("click", () => afficherDetail(run.run_id, tr));
                tr.addEventListener("keydown", (evenement) => {
                    if (evenement.key === "Enter") {
                        afficherDetail(run.run_id, tr);
                    }
                });
                corpsRuns.appendChild(tr);
            }
        } catch (erreur) {
            etatVide.hidden = false;
            etatVide.textContent = "Impossible de charger les exécutions : " + erreur.message;
        }
    }

    chargerRuns();
});
