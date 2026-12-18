"""Création interactive d'un utilisateur applicatif.

Le mot de passe est toujours saisi de façon masquée et confirmée. Il n'est
jamais accepté en argument de ligne de commande ni écrit dans le journal.
"""

import argparse
import getpass
import sqlite3
import sys
from pathlib import Path

from app.auth import hacher_mot_de_passe, valider_nom_utilisateur
from app.config import CHEMIN_BD_DEFAUT
from app.database import fermer_connexion, initialiser_base_application, ouvrir_connexion, transaction
from scripts.dataops_lib import maintenant_utc

ROLES_VALIDES = ("admin", "lecteur")


def creer_utilisateur(
    nom: str,
    mot_de_passe: str,
    role: str,
    *,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
) -> dict:
    """Crée un utilisateur après validation et retourne ses métadonnées publiques."""
    nom_valide = valider_nom_utilisateur(nom)
    role_valide = (role or "").strip().lower()
    if role_valide not in ROLES_VALIDES:
        raise ValueError("Le rôle doit être 'admin' ou 'lecteur'")
    empreinte = hacher_mot_de_passe(mot_de_passe)

    initialiser_base_application(chemin_bd)
    connexion = ouvrir_connexion(chemin_bd)
    try:
        try:
            with transaction(connexion):
                curseur = connexion.execute(
                    """
                    INSERT INTO utilisateurs (nom, hash_mot_de_passe, role, cree_le)
                    VALUES (?, ?, ?, ?)
                    """,
                    (nom_valide, empreinte, role_valide, maintenant_utc()),
                )
                identifiant = int(curseur.lastrowid)
        except sqlite3.IntegrityError as exc:
            raise ValueError("Ce nom d'utilisateur existe déjà") from exc
    finally:
        fermer_connexion(connexion)

    return {
        "id": identifiant,
        "nom": nom_valide,
        "role": role_valide,
    }


def main(
    argv: list[str] | None = None,
    *,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    input_func=input,
    getpass_func=None,
) -> int:
    """Point d'entrée CLI ; les fonctions de saisie sont injectables pour les tests."""
    if getpass_func is None:
        getpass_func = getpass.getpass

    analyseur = argparse.ArgumentParser(
        description="Créer un utilisateur de l'application Maintenance Prédictive"
    )
    analyseur.add_argument("--role", required=True, choices=ROLES_VALIDES)
    arguments = analyseur.parse_args(argv)

    nom = input_func("Nom d'utilisateur : ").strip()
    mot_de_passe = getpass_func("Mot de passe : ")
    confirmation = getpass_func("Confirmer le mot de passe : ")
    if mot_de_passe != confirmation:
        print("Erreur : les deux mots de passe ne correspondent pas.", file=sys.stderr)
        return 2

    try:
        utilisateur = creer_utilisateur(
            nom,
            mot_de_passe,
            arguments.role,
            chemin_bd=chemin_bd,
        )
    except ValueError as exc:
        print(f"Erreur : {exc}", file=sys.stderr)
        return 2

    print(f"Utilisateur '{utilisateur['nom']}' créé avec le rôle '{utilisateur['role']}'.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
