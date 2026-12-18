"""Configuration centralisée de l'application locale.

Aucun secret n'est stocké ici : les valeurs sensibles sont lues depuis le
fichier ``.env`` ou depuis les variables d'environnement du processus.
"""

import os
from pathlib import Path

RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_BD_DEFAUT = RACINE_PROJET / "data" / "db" / "projet.db"
CHEMIN_ENV = RACINE_PROJET / ".env"


def charger_fichier_env(chemin: Path | str = CHEMIN_ENV) -> dict[str, str]:
    """Lit un fichier ``.env`` simple sans imposer de dépendance externe."""
    chemin = Path(chemin)
    valeurs: dict[str, str] = {}
    if not chemin.is_file():
        return valeurs
    for ligne in chemin.read_text(encoding="utf-8").splitlines():
        ligne = ligne.strip()
        if not ligne or ligne.startswith("#") or "=" not in ligne:
            continue
        cle, valeur = ligne.split("=", 1)
        cle = cle.strip()
        valeur = valeur.strip().strip('"').strip("'")
        if cle:
            valeurs[cle] = valeur
    return valeurs


def parametre(nom: str, defaut: str | None = None) -> str | None:
    """Retourne une variable d'environnement, puis la valeur du fichier ``.env``."""
    return os.environ.get(nom, charger_fichier_env().get(nom, defaut))


# Base SQLite : une connexion par thread, délai d'attente raisonnable des verrous.
SQLITE_TIMEOUT_S = 30.0

# Orchestrateur maison : les durées sont en secondes.
DAG_ID_PIPELINE = "pipeline_principal"
MAX_TENTATIVES_DEFAUT = 3
DELAI_INITIAL_RETRY_S = 0.5
TIMEOUT_ETAPE_DEFAUT_S = 300.0
SLA_RUN_DEFAUT_S = 600.0
INTERVALLE_POLL_RUN_S = 1.0

# Session applicative (utilisée par l'authentification et les routes).
SESSION_EXPIRATION_MINUTES = 30
SECRET_KEY_MIN_LONGUEUR = 32
FLASK_HOST = parametre("FLASK_HOST", "127.0.0.1") or "127.0.0.1"
try:
    FLASK_PORT = int(parametre("FLASK_PORT", "5000") or "5000")
except ValueError:
    FLASK_PORT = 5000
