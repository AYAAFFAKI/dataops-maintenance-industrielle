/* Page « Notifications » : cartes par niveau, triées par date, marquage comme lu. */
"use strict";

document.addEventListener("DOMContentLoaded", () => {
    const liste = document.getElementById("liste-notifications");

    function classeNiveau(niveau) {
        if (niveau === "erreur") {
            return "niveau-erreur";
        }
        if (niveau === "alerte machine") {
            return "niveau-alerte";
        }
        return "niveau-info";
    }

    function creerCarte(notification) {
        const carte = document.createElement("article");
        carte.className = "carte carte-notification " + classeNiveau(notification.niveau) + (notification.lue ? "" : " non-lue");

        const corps = document.createElement("div");

        const titre = document.createElement("h3");
        if (!notification.lue) {
            const point = document.createElement("span");
            point.className = "indicateur-non-lue";
            point.title = "Non lue";
            titre.appendChild(point);
        }
        titre.appendChild(document.createTextNode(notification.titre || libelleEtat(notification.niveau)));
        corps.appendChild(titre);

        const meta = document.createElement("div");
        meta.className = "meta-notification";
        const badge = creerBadge(notification.niveau === "alerte machine" ? "alerte" : notification.niveau);
        meta.appendChild(badge);
        const date = document.createElement("span");
        date.textContent = formaterDate(notification.date_creation);
        meta.appendChild(date);
        if (notification.run_id) {
            const run = document.createElement("span");
            run.className = "monospace";
            run.textContent = notification.run_id;
            meta.appendChild(run);
        }
        corps.appendChild(meta);

        const message = document.createElement("p");
        message.textContent = notification.message || "";
        corps.appendChild(message);
        carte.appendChild(corps);

        if (!notification.lue) {
            const bouton = document.createElement("button");
            bouton.type = "button";
            bouton.className = "bouton-discret";
            bouton.textContent = "Marquer comme lue";
            bouton.addEventListener("click", async () => {
                bouton.disabled = true;
                try {
                    const reponse = await posterJSON("/api/notifications/" + notification.id_notification + "/lu", {});
                    mettreAJourBadgeMenu(reponse.non_lues);
                    carte.classList.remove("non-lue");
                    bouton.remove();
                    const point = titre.querySelector(".indicateur-non-lue");
                    if (point) {
                        point.remove();
                    }
                } catch (erreur) {
                    bouton.disabled = false;
                    bouton.textContent = "Erreur : " + erreur.message;
                }
            });
            carte.appendChild(bouton);
        }
        return carte;
    }

    async function chargerNotifications() {
        try {
            const donnees = await recupererJSON("/api/notifications");
            mettreAJourBadgeMenu(donnees.non_lues);
            liste.textContent = "";
            if (!donnees.notifications.length) {
                const vide = document.createElement("div");
                vide.className = "etat-vide";
                vide.textContent = "Aucune notification pour le moment.";
                liste.appendChild(vide);
                return;
            }
            for (const notification of donnees.notifications) {
                liste.appendChild(creerCarte(notification));
            }
        } catch (erreur) {
            liste.textContent = "";
            const vide = document.createElement("div");
            vide.className = "etat-vide";
            vide.textContent = "Impossible de charger les notifications : " + erreur.message;
            liste.appendChild(vide);
        }
    }

    chargerNotifications();
});
