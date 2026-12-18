"""Connexion simple : hachage des mots de passe, session et audit minimal.

La sécurité avancée (CSRF, limitation des tentatives, en-têtes de sécurité)
est volontairement hors périmètre : elle est prise en charge par d'autres
personnes. Il ne reste ici que la connexion simple décrite dans le cahier des
charges.
"""

import json
import time
from pathlib import Path

from flask import session
from werkzeug.security import check_password_hash, generate_password_hash

from app.database import fermer_connexion, ouvrir_connexion, transaction
from scripts.dataops_lib import maintenant_utc

MESSAGE_CONNEXION_GENERIQUE = "Nom d'utilisateur ou mot de passe invalide."
LONGUEUR_MIN_MOT_DE_PASSE = 12


def valider_nom_utilisateur(nom: str) -> str:
    """Valide et retourne un nom d'utilisateur simple, sans espace superflu."""
    nom_valide = (nom or "").strip()
    if not 3 <= len(nom_valide) <= 64:
        raise ValueError("Le nom d'utilisateur doit contenir entre 3 et 64 caractères")
    if any(caractere.isspace() for caractere in nom_valide):
        raise ValueError("Le nom d'utilisateur ne doit pas contenir d'espace")
    return nom_valide


def valider_mot_de_passe(mot_de_passe: str) -> None:
    """Impose un mot de passe non trivial sans jamais le journaliser."""
    if len(mot_de_passe or "") < LONGUEUR_MIN_MOT_DE_PASSE:
        raise ValueError(
            f"Le mot de passe doit contenir au moins {LONGUEUR_MIN_MOT_DE_PASSE} caractères"
        )


def hacher_mot_de_passe(mot_de_passe: str) -> str:
    """Retourne un hachage Werkzeug salé du mot de passe."""
    valider_mot_de_passe(mot_de_passe)
    return generate_password_hash(mot_de_passe)


def verifier_identifiants(
    chemin_bd: Path | str,
    nom: str,
    mot_de_passe: str,
) -> dict | None:
    """Vérifie un couple identifiant/mot de passe contre la table ``utilisateurs``."""
    nom = (nom or "").strip()
    if not nom or not mot_de_passe:
        return None

    connexion = ouvrir_connexion(chemin_bd)
    try:
        ligne = connexion.execute(
            "SELECT id, nom, hash_mot_de_passe, role, cree_le FROM utilisateurs WHERE nom = ?",
            (nom,),
        ).fetchone()
    finally:
        fermer_connexion(connexion)

    if ligne is None:
        return None
    if not check_password_hash(ligne["hash_mot_de_passe"], mot_de_passe):
        return None
    return dict(ligne)


def journaliser_action(
    chemin_bd: Path | str,
    *,
    nom_utilisateur: str | None,
    action: str,
    parametres: dict | None = None,
    resultat: str,
) -> None:
    """Insère une ligne d'audit applicative sans secret dans ``journal_actions``."""
    parametres_json = json.dumps(parametres or {}, ensure_ascii=False, sort_keys=True)
    connexion = ouvrir_connexion(chemin_bd)
    try:
        with transaction(connexion):
            connexion.execute(
                """
                INSERT INTO journal_actions (date_action, nom_utilisateur, action, parametres, resultat)
                VALUES (?, ?, ?, ?, ?)
                """,
                (maintenant_utc(), nom_utilisateur, action, parametres_json, resultat),
            )
    finally:
        fermer_connexion(connexion)


def connecter_utilisateur(utilisateur: dict) -> None:
    """Ouvre une session applicative régénérée pour l'utilisateur authentifié."""
    session.clear()
    session.permanent = True
    session["utilisateur_id"] = int(utilisateur["id"])
    session["nom_utilisateur"] = utilisateur["nom"]
    session["role"] = utilisateur["role"]
    session["derniere_activite"] = time.time()


def deconnecter_utilisateur() -> None:
    """Ferme complètement la session applicative courante."""
    session.clear()


def utilisateur_depuis_session() -> dict | None:
    """Retourne les informations non sensibles de l'utilisateur connecté."""
    identifiant = session.get("utilisateur_id")
    if identifiant is None:
        return None
    return {
        "id": int(identifiant),
        "nom": session.get("nom_utilisateur", ""),
        "role": session.get("role", ""),
    }
