"""Utilitaires communs DataOps du projet batch local.

Contenu :
- horodatage UTC et logging structuré JSON ;
- écriture atomique de fichiers JSON ;
- création idempotente de la table technique ``pipeline_runs``.

Le module ne contient aucun appel à un service externe. Les tables
Bronze/Silver/Gold restent gérées par les modules métier.
"""

import json
import logging
import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from scripts.base_donnees import CHEMIN_BD_DEFAUT, ouvrir_connexion

RACINE_PROJET = Path(__file__).resolve().parent.parent
DOSSIER_DATA = RACINE_PROJET / "data"


def maintenant_utc() -> str:
    """Horodatage UTC ISO-8601 à la seconde."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class _FormatJSON(logging.Formatter):
    """Formateur JSON simple : une ligne par événement."""

    def format(self, record: logging.LogRecord) -> str:
        donnees = {
            "ts": maintenant_utc(),
            "niveau": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        donnees.update(getattr(record, "champs", {}))
        return json.dumps(donnees, ensure_ascii=False)


def obtenir_logger(nom: str = "dataops") -> logging.Logger:
    """Retourne un logger JSON sans handler dupliqué."""
    logger = logging.getLogger(nom)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(_FormatJSON())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def journaliser(logger: logging.Logger, message: str, niveau: int = logging.INFO, **champs) -> None:
    """Écrit un événement avec des champs structurés."""
    logger.log(niveau, message, extra={"champs": champs})


def ecrire_json_atomique(chemin: Path | str, donnees: dict) -> Path:
    """Écrit un JSON via un fichier temporaire puis un remplacement atomique."""
    chemin = Path(chemin)
    chemin.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=chemin.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(donnees, f, indent=2, ensure_ascii=False)
        os.replace(tmp, chemin)
    except Exception:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise
    return chemin


def creer_tables_dataops(connexion: sqlite3.Connection) -> None:
    """Crée la table d'audit ``pipeline_runs`` si elle n'existe pas."""
    with connexion:
        connexion.execute(
            """
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                run_id TEXT NOT NULL,
                dag_id TEXT NOT NULL,
                date_debut TEXT NOT NULL,
                date_fin TEXT,
                statut TEXT NOT NULL,
                duree_s REAL,
                nb_lignes INTEGER,
                details TEXT,
                PRIMARY KEY (run_id, dag_id)
            )
            """
        )


def initialiser_dataops(chemin_bd: Path | str = CHEMIN_BD_DEFAUT) -> Path:
    """Crée les dossiers techniques utiles et la table d'audit. Idempotent."""
    (DOSSIER_DATA / "output").mkdir(parents=True, exist_ok=True)
    Path(chemin_bd).parent.mkdir(parents=True, exist_ok=True)
    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_tables_dataops(connexion)
    finally:
        connexion.close()
    return Path(chemin_bd)
