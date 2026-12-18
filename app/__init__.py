"""Application Flask Maintenance Prédictive – Pipeline DataOps."""

from datetime import timedelta
from pathlib import Path

from flask import Flask

from app.config import (
    SECRET_KEY_MIN_LONGUEUR,
    SESSION_EXPIRATION_MINUTES,
    parametre,
)

RACINE_PROJET_DEFAUT = Path(__file__).resolve().parent.parent


def _resoudre_cle_secrete(configuration: dict) -> str:
    """Lit la clé depuis la configuration de test, l'environnement ou ``.env``."""
    if "SECRET_KEY" in configuration:
        secret = configuration.get("SECRET_KEY")
    else:
        secret = parametre("SECRET_KEY")
    if not secret or secret == "remplacer_par_une_cle_aleatoire_longue":
        raise RuntimeError(
            "SECRET_KEY est absente. Copiez .env.example en .env et renseignez une clé longue et aléatoire."
        )
    if len(str(secret)) < SECRET_KEY_MIN_LONGUEUR:
        raise RuntimeError("SECRET_KEY est trop courte pour signer les sessions")
    return str(secret)


def create_app(configuration: dict | None = None) -> Flask:
    """Fabrique l'application Flask.

    ``configuration`` sert uniquement aux tests et aux déploiements contrôlés ;
    en production, ``SECRET_KEY`` provient de ``.env`` ou de l'environnement.
    """
    configuration = dict(configuration or {})
    configuration["SECRET_KEY"] = _resoudre_cle_secrete(configuration)

    racine = Path(configuration.pop("RACINE_PROJET", None) or RACINE_PROJET_DEFAUT)
    configuration.setdefault("CHEMIN_BD", racine / "data" / "db" / "projet.db")

    application = Flask(__name__)
    application.config.update(
        SECRET_KEY=configuration["SECRET_KEY"],
        RACINE_PROJET=racine,
        CHEMIN_BD=configuration["CHEMIN_BD"],
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Lax",
        SESSION_REFRESH_EACH_REQUEST=True,
        SESSION_EXPIRATION_SECONDES=float(SESSION_EXPIRATION_MINUTES * 60),
    )
    application.config.update(configuration)
    application.permanent_session_lifetime = timedelta(
        seconds=float(application.config["SESSION_EXPIRATION_SECONDES"])
    )

    from app.routes import enregistrer_routes

    enregistrer_routes(application)
    return application
