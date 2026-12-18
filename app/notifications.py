"""Notifications internes persistées dans SQLite.

Trois événements produisent une notification : échec définitif d'une étape,
nouvelle alerte machine active jamais notifiée, et fichiers rejetés en
quarantaine pendant un run. Toutes les écritures sont dédupliquées par
``notifications.cle_dedup`` et, pour les alertes machines, par la table
héritée ``alertes_envoyees``.
"""

from pathlib import Path

from app.config import CHEMIN_BD_DEFAUT
from app.database import fermer_connexion, ouvrir_connexion, transaction
from scripts.dataops_lib import maintenant_utc

NIVEAU_ERREUR = "erreur"
NIVEAU_ALERTE_MACHINE = "alerte machine"
NIVEAU_INFO = "info"
NIVEAUX_VALIDES = {NIVEAU_ERREUR, NIVEAU_ALERTE_MACHINE, NIVEAU_INFO}


def _creer_notification(
    connexion,
    *,
    niveau: str,
    titre: str,
    message: str,
    cle_dedup: str,
    run_id: str | None = None,
    alerte_id: str | None = None,
    date_creation: str | None = None,
) -> dict:
    """Insère une notification sur une connexion déjà ouverte, sans doublon."""
    if niveau not in NIVEAUX_VALIDES:
        raise ValueError("Niveau de notification invalide")
    if not titre.strip() or not message.strip() or not cle_dedup.strip():
        raise ValueError("Titre, message et clé de déduplication sont obligatoires")

    horodatage = date_creation or maintenant_utc()
    curseur = connexion.execute(
        """
        INSERT OR IGNORE INTO notifications (
            niveau, titre, message, run_id, alerte_id, cle_dedup, lue, date_creation, date_lecture
        ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, NULL)
        """,
        (niveau, titre, message, run_id, alerte_id, cle_dedup, horodatage),
    )
    ligne = connexion.execute(
        "SELECT * FROM notifications WHERE cle_dedup = ?",
        (cle_dedup,),
    ).fetchone()
    return {
        "cree": curseur.rowcount == 1,
        "notification": dict(ligne) if ligne is not None else None,
        "cle_dedup": cle_dedup,
    }


def notifier_erreur_etape(
    evenement: dict,
    *,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
) -> dict:
    """Crée la notification d'un échec définitif d'étape.

    L'exécuteur n'appelle ce callback qu'après épuisement des tentatives ; la
    clé unique protège en outre contre toute réécriture si le callback est
    rejoué avec le même run et la même étape.
    """
    run_id = str(evenement.get("run_id") or "").strip()
    nom_etape = str(evenement.get("nom_etape") or "").strip()
    if not run_id or not nom_etape:
        raise ValueError("run_id et nom_etape sont requis pour notifier un échec")

    type_execution = evenement.get("type_execution") or "inconnu"
    tentatives = int(evenement.get("tentatives") or 0)
    erreur = str(evenement.get("message") or "erreur inconnue")[:500]
    titre = f"Échec définitif de l'étape {nom_etape}"
    message = (
        f"Le run {run_id} ({type_execution}) a échoué à l'étape '{nom_etape}' "
        f"après {tentatives} tentative(s). Erreur : {erreur}"
    )
    cle = "erreur:" + run_id + ":" + nom_etape

    connexion = ouvrir_connexion(chemin_bd)
    try:
        with transaction(connexion):
            return _creer_notification(
                connexion,
                niveau=NIVEAU_ERREUR,
                titre=titre,
                message=message,
                run_id=run_id,
                cle_dedup=cle,
            )
    finally:
        fermer_connexion(connexion)


def notifier_alertes_actives(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    *,
    run_id: str | None = None,
) -> dict:
    """Notifie les alertes machine ``ACTIVE`` jamais envoyées, sans doublon.

    ``alertes_envoyees`` contient déjà la baseline historique de l'ancien
    système. Une alerte présente dans cette table n'est donc jamais notifiée à
    nouveau, même si la table ``notifications`` est encore vide.
    """
    connexion = ouvrir_connexion(chemin_bd)
    try:
        lignes = connexion.execute(
            """
            SELECT
                g.alerte_id,
                g.udi,
                g.machine_id,
                g.nom_machine,
                g.date_mesure,
                g.motifs_risque
            FROM gold_alertes AS g
            LEFT JOIN alertes_envoyees AS e
                ON e.alerte_id = g.alerte_id
            WHERE g.etat_alerte = 'ACTIVE'
              AND e.alerte_id IS NULL
            ORDER BY g.alerte_id ASC
            """
        ).fetchall()

        creees = []
        horodatage = maintenant_utc()
        with transaction(connexion):
            for ligne in lignes:
                alerte_id = ligne["alerte_id"]
                machine = ligne["nom_machine"] or ligne["machine_id"]
                titre = f"Alerte machine {ligne['machine_id']}"
                message = (
                    f"Nouvelle alerte ACTIVE {alerte_id} sur {machine} "
                    f"(relevé UDI {ligne['udi']}, {ligne['date_mesure']}). "
                    f"Motifs : {ligne['motifs_risque']}"
                )
                resultat = _creer_notification(
                    connexion,
                    niveau=NIVEAU_ALERTE_MACHINE,
                    titre=titre,
                    message=message,
                    run_id=run_id,
                    alerte_id=alerte_id,
                    cle_dedup="alerte_machine:" + alerte_id,
                    date_creation=horodatage,
                )
                if resultat["cree"]:
                    creees.append(alerte_id)
                connexion.execute(
                    "INSERT OR IGNORE INTO alertes_envoyees (alerte_id, date_envoi) VALUES (?, ?)",
                    (alerte_id, horodatage),
                )

        return {
            "nb_alertes_candidates": len(lignes),
            "nb_notifications_creees": len(creees),
            "alertes_creees": creees,
        }
    finally:
        fermer_connexion(connexion)


def notifier_quarantaine_run(
    run_id: str,
    fichiers: list[dict],
    *,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
) -> dict:
    """Crée au plus une notification ``info`` de quarantaine pour un run."""
    run_id = str(run_id or "").strip()
    if not run_id:
        raise ValueError("run_id est requis pour une notification de quarantaine")
    fichiers = list(fichiers or [])
    if not fichiers:
        return {"cree": False, "notification": None, "cle_dedup": "quarantaine:" + run_id}

    noms = [str(f.get("nom_fichier", "inconnu")) for f in fichiers]
    extrait = ", ".join(noms[:5])
    if len(noms) > 5:
        extrait += f", +{len(noms) - 5} autre(s)"
    titre = "Fichiers rejetés en quarantaine"
    message = (
        f"{len(noms)} fichier(s) ont été rejetés en quarantaine pendant le run "
        f"{run_id} : {extrait}"
    )

    connexion = ouvrir_connexion(chemin_bd)
    try:
        with transaction(connexion):
            return _creer_notification(
                connexion,
                niveau=NIVEAU_INFO,
                titre=titre,
                message=message,
                run_id=run_id,
                cle_dedup="quarantaine:" + run_id,
            )
    finally:
        fermer_connexion(connexion)


def lister_notifications(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    *,
    limite: int = 100,
    inclure_lues: bool = True,
    decalage: int = 0,
) -> list[dict]:
    """Retourne les notifications triées de la plus récente à la plus ancienne."""
    limite = int(limite)
    decalage = int(decalage)
    if not 1 <= limite <= 500:
        raise ValueError("limite doit être comprise entre 1 et 500")
    if decalage < 0:
        raise ValueError("decalage ne peut pas être négatif")

    if inclure_lues:
        sql = """
            SELECT * FROM notifications
            ORDER BY date_creation DESC, id_notification DESC
            LIMIT ? OFFSET ?
        """
        parametres = (limite, decalage)
    else:
        sql = """
            SELECT * FROM notifications
            WHERE lue = 0
            ORDER BY date_creation DESC, id_notification DESC
            LIMIT ? OFFSET ?
        """
        parametres = (limite, decalage)

    connexion = ouvrir_connexion(chemin_bd)
    try:
        lignes = connexion.execute(sql, parametres).fetchall()
        return [dict(ligne) for ligne in lignes]
    finally:
        fermer_connexion(connexion)


def compter_notifications_non_lues(chemin_bd: Path | str = CHEMIN_BD_DEFAUT) -> int:
    """Retourne le nombre de notifications non lues."""
    connexion = ouvrir_connexion(chemin_bd)
    try:
        return int(
            connexion.execute(
                "SELECT COUNT(*) FROM notifications WHERE lue = 0"
            ).fetchone()[0]
        )
    finally:
        fermer_connexion(connexion)


def marquer_notification_lue(
    id_notification: int,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
) -> bool:
    """Marque une notification comme lue ; retourne ``True`` si son état change."""
    identifiant = int(id_notification)
    if identifiant < 1:
        raise ValueError("id_notification invalide")

    connexion = ouvrir_connexion(chemin_bd)
    try:
        with transaction(connexion):
            curseur = connexion.execute(
                """
                UPDATE notifications
                SET lue = 1, date_lecture = ?
                WHERE id_notification = ? AND lue = 0
                """,
                (maintenant_utc(), identifiant),
            )
        return curseur.rowcount == 1
    finally:
        fermer_connexion(connexion)
