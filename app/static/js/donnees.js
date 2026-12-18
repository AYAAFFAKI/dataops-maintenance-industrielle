/* Page « Données » : consultation en lecture seule des jeux de données. */
"use strict";

document.addEventListener("DOMContentLoaded", () => {
    const onglets = document.getElementById("onglets-jeux");
    const barreFiltres = document.getElementById("barre-filtres");
    const conteneur = document.getElementById("conteneur-donnees");
    const entete = document.getElementById("entete-donnees");
    const corps = document.getElementById("corps-donnees");
    const etatVide = document.getElementById("etat-vide-donnees");
    const pagination = document.getElementById("pagination");
    const libellePagination = document.getElementById("libelle-pagination");
    const boutonPrecedent = document.getElementById("page-precedente");
    const boutonSuivant = document.getElementById("page-suivante");

    const etat = {
        jeux: [],
        jeu: null,
        page: 1,
        taille: 50,
        tri: null,
        sens: null,
        filtres: {},
    };

    function construireURL() {
        const parametres = new URLSearchParams();
        parametres.set("page", String(etat.page));
        parametres.set("taille", String(etat.taille));
        if (etat.tri) {
            parametres.set("tri", etat.tri);
            parametres.set("sens", etat.sens || "asc");
        }
        for (const [cle, valeur] of Object.entries(etat.filtres)) {
            if (valeur) {
                parametres.set(cle, valeur);
            }
        }
        return "/api/donnees/" + encodeURIComponent(etat.jeu) + "?" + parametres.toString();
    }

    function formaterCellule(valeur, type) {
        if (valeur === null || valeur === undefined) {
            return "—";
        }
        if (type === "numerique" && typeof valeur === "number") {
            return Number.isInteger(valeur) ? String(valeur) : valeur.toFixed(2);
        }
        return String(valeur);
    }

    function afficherTableau(donnees) {
        entete.textContent = "";
        corps.textContent = "";

        const ligneEntete = document.createElement("tr");
        for (const colonne of donnees.colonnes) {
            const th = document.createElement("th");
            th.className = "triable" + (colonne.type === "numerique" ? " numerique" : "");
            th.textContent = colonne.nom;
            if (donnees.tri === colonne.nom) {
                th.textContent += donnees.sens === "asc" ? " ▲" : " ▼";
            }
            th.title = "Trier par " + colonne.nom;
            th.addEventListener("click", () => {
                if (etat.tri === colonne.nom) {
                    etat.sens = etat.sens === "asc" ? "desc" : "asc";
                } else {
                    etat.tri = colonne.nom;
                    etat.sens = "asc";
                }
                etat.page = 1;
                charger();
            });
            ligneEntete.appendChild(th);
        }
        entete.appendChild(ligneEntete);

        for (const ligne of donnees.lignes) {
            const tr = document.createElement("tr");
            for (const colonne of donnees.colonnes) {
                const td = document.createElement("td");
                const valeur = ligne[colonne.nom];
                if (colonne.type === "numerique") {
                    td.className = "numerique";
                } else if (colonne.type === "identifiant") {
                    td.className = "identifiant";
                }
                if (colonne.nom === "cause") {
                    td.className = "cellule-cause";
                    td.title = valeur || "";
                }
                td.textContent = formaterCellule(valeur, colonne.type);
                tr.appendChild(td);
            }
            corps.appendChild(tr);
        }

        conteneur.hidden = donnees.lignes.length === 0;
        etatVide.hidden = donnees.lignes.length > 0;
        if (!donnees.lignes.length) {
            etatVide.textContent = "Aucune ligne ne correspond à ces critères.";
        }

        pagination.hidden = donnees.total === 0;
        libellePagination.textContent =
            "Page " + donnees.page + "/" + donnees.pages + " — " + donnees.total + " ligne(s) au total";
        boutonPrecedent.disabled = donnees.page <= 1;
        boutonSuivant.disabled = donnees.page >= donnees.pages;
    }

    async function charger() {
        try {
            const donnees = await recupererJSON(construireURL());
            afficherTableau(donnees);
        } catch (erreur) {
            conteneur.hidden = true;
            pagination.hidden = true;
            etatVide.hidden = false;
            etatVide.textContent = "Consultation impossible : " + erreur.message;
        }
    }

    function construireFiltres(jeu) {
        barreFiltres.textContent = "";
        barreFiltres.hidden = jeu.filtres.length === 0;
        etat.filtres = {};
        for (const filtre of jeu.filtres) {
            const conteneurChamp = document.createElement("div");
            conteneurChamp.className = "champ";
            const label = document.createElement("label");
            const idChamp = "filtre-" + filtre.cle;
            label.htmlFor = idChamp;
            label.textContent = filtre.libelle;
            const champ = document.createElement("input");
            champ.id = idChamp;
            champ.name = filtre.cle;
            champ.type = filtre.type === "date" ? "date" : "text";
            conteneurChamp.appendChild(label);
            conteneurChamp.appendChild(champ);
            barreFiltres.appendChild(conteneurChamp);
        }
        if (jeu.filtres.length) {
            const boutonFiltrer = document.createElement("button");
            boutonFiltrer.type = "submit";
            boutonFiltrer.textContent = "Filtrer";
            barreFiltres.appendChild(boutonFiltrer);
        }
    }

    barreFiltres.addEventListener("submit", (evenement) => {
        evenement.preventDefault();
        etat.filtres = {};
        for (const champ of barreFiltres.querySelectorAll("input")) {
            etat.filtres[champ.name] = champ.value.trim();
        }
        etat.page = 1;
        charger();
    });

    function choisirJeu(cle) {
        etat.jeu = cle;
        etat.page = 1;
        etat.tri = null;
        etat.sens = null;
        const jeu = etat.jeux.find((j) => j.cle === cle);
        for (const bouton of onglets.querySelectorAll("button")) {
            bouton.classList.toggle("actif", bouton.dataset.jeu === cle);
        }
        construireFiltres(jeu);
        charger();
    }

    boutonPrecedent.addEventListener("click", () => {
        etat.page -= 1;
        charger();
    });
    boutonSuivant.addEventListener("click", () => {
        etat.page += 1;
        charger();
    });

    (async () => {
        try {
            const donnees = await recupererJSON("/api/donnees");
            etat.jeux = donnees.jeux;
            onglets.textContent = "";
            for (const jeu of donnees.jeux) {
                const bouton = document.createElement("button");
                bouton.type = "button";
                bouton.dataset.jeu = jeu.cle;
                bouton.textContent = jeu.libelle;
                bouton.setAttribute("role", "tab");
                bouton.addEventListener("click", () => choisirJeu(jeu.cle));
                onglets.appendChild(bouton);
            }
            if (donnees.jeux.length) {
                choisirJeu(donnees.jeux[0].cle);
            } else {
                etatVide.textContent = "Aucun jeu de données n'est disponible.";
            }
        } catch (erreur) {
            etatVide.textContent = "Impossible de charger la liste des jeux : " + erreur.message;
        }
    })();
});
