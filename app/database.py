"""Accès SQLite centralisé et migrations de l'application.

Les routes Flask, l'authentification, les notifications et l'orchestrateur
ouvrent leurs connexions via ce module. La règle est « une connexion par
thread » : aucun objet connexion n'est partagé entre threads.

La migration applicative est volontairement simple et versionnée par
``PRAGMA user_version``. Elle est idempotente, crée une sauvegarde avant la
première modification structurelle d'une base existante et préserve les
données métier déjà présentes.
"""

import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from app.config import CHEMIN_BD_DEFAUT, SQLITE_TIMEOUT_S
from scripts.base_donnees import (
    creer_tables,
    creer_tables_etat_incremental,
    creer_tables_gold,
    creer_vue_silver_enrichie,
    migrer_schema_bloc6,
)
from scripts.dataops_lib import creer_tables_dataops

VERSION_SCHEMA_APPLICATION = 1

TABLES_APPLICATION = (
    "etapes_run",
    "notifications",
    "utilisateurs",
    "journal_actions",
    "alertes_envoyees",
)
COLONNES_PIPELINE_RUNS_APPLICATION = {
    "type_execution": "TEXT",
    "utilisateur": "TEXT",
    "sla_respecte": "INTEGER",
}
STATUTS_ETAPES = (
    "en_attente",
    "en_cours",
    "reussie",
    "echouee",
    "reessai",
    "ignoree",
    "quarantaine",
)
_MOTIF_IDENTIFIANT_SQL = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def identifiant_sql(nom: str) -> str:
    """Retourne un identifiant SQL interne strictement validé et cité.

    SQLite ne permet pas de paramétrer les noms de tables ou de colonnes. Les
    identifiants dynamiques sont donc limités aux noms internes simples déjà
    contrôlés par le code ; toutes les valeurs, elles, restent paramétrées.
    """
    if not _MOTIF_IDENTIFIANT_SQL.fullmatch(nom):
        raise ValueError("Identifiant SQL interne invalide")
    return '"' + nom + '"'


def ouvrir_connexion(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    *,
    timeout: float = SQLITE_TIMEOUT_S,
    activer_wal: bool = True,
) -> sqlite3.Connection:
    """Ouvre une connexion SQLite configurée pour un seul thread appelant.

    Le mode WAL est activé pour permettre les lectures de l'interface pendant
    l'écriture séquentielle du pipeline. Il est compatible avec les transactions
    courtes déjà utilisées par les modules métier et a été vérifié sur copie.
    """
    chemin_bd = Path(chemin_bd)
    if str(chemin_bd) != ":memory:":
        chemin_bd.parent.mkdir(parents=True, exist_ok=True)
    connexion = sqlite3.connect(str(chemin_bd), timeout=timeout)
    connexion.row_factory = sqlite3.Row
    connexion.execute("PRAGMA foreign_keys = ON")
    connexion.execute("PRAGMA busy_timeout = " + str(int(timeout * 1000)))
    if activer_wal:
        connexion.execute("PRAGMA journal_mode = WAL")
    return connexion


def fermer_connexion(connexion: sqlite3.Connection | None) -> None:
    """Ferme proprement une connexion SQLite si elle est ouverte."""
    if connexion is not None:
        connexion.close()


@contextmanager
def transaction(connexion: sqlite3.Connection):
    """Gère une transaction courte avec commit ou rollback explicite."""
    try:
        yield connexion
    except Exception:
        connexion.rollback()
        raise
    else:
        connexion.commit()


def _table_existe(connexion: sqlite3.Connection, nom: str) -> bool:
    """Indique si une table existe dans le schéma SQLite."""
    return connexion.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (nom,),
    ).fetchone() is not None


def _colonnes_table(connexion: sqlite3.Connection, nom: str) -> set[str]:
    """Retourne les noms de colonnes d'une table existante."""
    if not _table_existe(connexion, nom):
        return set()
    return {
        ligne["name"]
        for ligne in connexion.execute("PRAGMA table_info(" + identifiant_sql(nom) + ")")
    }


def sauvegarder_base(chemin_bd: Path | str) -> Path | None:
    """Crée une copie de sauvegarde horodatée de la base avec l'API SQLite.

    Retourne ``None`` si la base n'existe pas encore. Le nom est suffixé si
    plusieurs migrations sont testées dans la même seconde.
    """
    chemin_bd = Path(chemin_bd)
    if not chemin_bd.is_file():
        return None

    horodatage = datetime.now().strftime("%Y%m%d_%H%M%S")
    base = chemin_bd.with_name(f"{chemin_bd.stem}.sauvegarde_{horodatage}{chemin_bd.suffix}")
    cible = base
    compteur = 1
    while cible.exists():
        cible = chemin_bd.with_name(
            f"{chemin_bd.stem}.sauvegarde_{horodatage}_{compteur}{chemin_bd.suffix}"
        )
        compteur += 1

    source = sqlite3.connect(str(chemin_bd), timeout=SQLITE_TIMEOUT_S)
    destination = sqlite3.connect(str(cible), timeout=SQLITE_TIMEOUT_S)
    try:
        source.backup(destination)
    finally:
        destination.close()
        source.close()
    return cible


def _creer_tables_application(connexion: sqlite3.Connection) -> list[str]:
    """Crée les tables applicatives et retourne les actions réalisées."""
    actions: list[str] = []

    definitions = {
        "etapes_run": """
            CREATE TABLE IF NOT EXISTS etapes_run (
                id_etape INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                nom_etape TEXT NOT NULL,
                ordre INTEGER NOT NULL,
                statut TEXT NOT NULL CHECK (statut IN (
                    'en_attente', 'en_cours', 'reussie', 'echouee',
                    'reessai', 'ignoree', 'quarantaine'
                )),
                tentative INTEGER NOT NULL DEFAULT 0,
                max_tentatives INTEGER NOT NULL DEFAULT 1,
                date_debut TEXT,
                date_fin TEXT,
                duree_s REAL,
                lignes_traitees INTEGER,
                message_erreur TEXT,
                logs TEXT,
                UNIQUE (run_id, nom_etape)
            )
        """,
        "notifications": """
            CREATE TABLE IF NOT EXISTS notifications (
                id_notification INTEGER PRIMARY KEY AUTOINCREMENT,
                niveau TEXT NOT NULL CHECK (niveau IN ('erreur', 'alerte machine', 'info')),
                titre TEXT NOT NULL,
                message TEXT NOT NULL,
                run_id TEXT,
                alerte_id TEXT,
                cle_dedup TEXT NOT NULL UNIQUE,
                lue INTEGER NOT NULL DEFAULT 0 CHECK (lue IN (0, 1)),
                date_creation TEXT NOT NULL,
                date_lecture TEXT
            )
        """,
        "utilisateurs": """
            CREATE TABLE IF NOT EXISTS utilisateurs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                nom TEXT NOT NULL UNIQUE,
                hash_mot_de_passe TEXT NOT NULL,
                role TEXT NOT NULL CHECK (role IN ('admin', 'lecteur')),
                cree_le TEXT NOT NULL
            )
        """,
        "journal_actions": """
            CREATE TABLE IF NOT EXISTS journal_actions (
                id_action INTEGER PRIMARY KEY AUTOINCREMENT,
                date_action TEXT NOT NULL,
                nom_utilisateur TEXT,
                action TEXT NOT NULL,
                parametres TEXT,
                resultat TEXT NOT NULL
            )
        """,
        "alertes_envoyees": """
            CREATE TABLE IF NOT EXISTS alertes_envoyees (
                alerte_id TEXT PRIMARY KEY,
                date_envoi TEXT NOT NULL
            )
        """,
    }

    index = (
        """
        CREATE INDEX IF NOT EXISTS idx_etapes_run_run_ordre
        ON etapes_run (run_id, ordre)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_notifications_lue_date
        ON notifications (lue, date_creation)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_journal_actions_date
        ON journal_actions (date_action)
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_journal_actions_utilisateur
        ON journal_actions (nom_utilisateur, action)
        """,
    )

    for nom, sql in definitions.items():
        existait = _table_existe(connexion, nom)
        connexion.execute(sql)
        if not existait:
            actions.append(f"table {nom} créée")
    for sql in index:
        connexion.execute(sql)

    if _table_existe(connexion, "checkpoint_stream"):
        connexion.execute("DROP TABLE checkpoint_stream")
        actions.append("table checkpoint_stream supprimée")

    if _table_existe(connexion, "pipeline_runs"):
        colonnes = _colonnes_table(connexion, "pipeline_runs")
        for nom_colonne, definition in COLONNES_PIPELINE_RUNS_APPLICATION.items():
            if definition not in {"TEXT", "INTEGER"}:
                raise ValueError("Définition de colonne de migration non autorisée")
            if nom_colonne not in colonnes:
                connexion.execute(
                    "ALTER TABLE pipeline_runs ADD COLUMN "
                    + identifiant_sql(nom_colonne)
                    + " "
                    + definition
                )
                actions.append(f"colonne pipeline_runs.{nom_colonne} ajoutée")

    return actions


def _assurer_structures_metier(connexion: sqlite3.Connection) -> None:
    """Applique les créations et migrations métier idempotentes déjà éprouvées."""
    creer_tables(connexion)
    creer_vue_silver_enrichie(connexion)
    migrer_schema_bloc6(connexion)
    creer_tables_etat_incremental(connexion)
    creer_tables_gold(connexion)
    creer_tables_dataops(connexion)


def _migration_necessaire(connexion: sqlite3.Connection) -> bool:
    """Détermine si la migration applicative version 1 doit être appliquée."""
    version = int(connexion.execute("PRAGMA user_version").fetchone()[0])
    if version < VERSION_SCHEMA_APPLICATION:
        return True
    if _table_existe(connexion, "checkpoint_stream"):
        return True
    if any(not _table_existe(connexion, nom) for nom in TABLES_APPLICATION):
        return True
    colonnes_runs = _colonnes_table(connexion, "pipeline_runs")
    return any(col not in colonnes_runs for col in COLONNES_PIPELINE_RUNS_APPLICATION)


def appliquer_migrations(connexion: sqlite3.Connection) -> list[str]:
    """Applique la migration applicative version 1 de manière idempotente."""
    actions: list[str] = []
    _assurer_structures_metier(connexion)
    with connexion:
        actions.extend(_creer_tables_application(connexion))
        connexion.execute("PRAGMA user_version = " + str(int(VERSION_SCHEMA_APPLICATION)))
    # Le changement de journal_mode ne doit pas être effectué dans la transaction DDL.
    mode = connexion.execute("PRAGMA journal_mode = WAL").fetchone()[0]
    actions.append(f"journal_mode={mode}")
    return actions


def initialiser_base_application(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    *,
    sauvegarder: bool = True,
) -> dict:
    """Initialise la base et applique les migrations applicatives si requises.

    Une sauvegarde est créée avant la première modification structurelle d'une
    base existante. La fonction peut être relancée sans créer de doublon ni
    modifier les données métier.
    """
    chemin_bd = Path(chemin_bd)

    connexion = ouvrir_connexion(chemin_bd, activer_wal=False)
    try:
        necessaire = _migration_necessaire(connexion)
    finally:
        fermer_connexion(connexion)

    chemin_sauvegarde = sauvegarder_base(chemin_bd) if necessaire and sauvegarder else None

    connexion = ouvrir_connexion(chemin_bd, activer_wal=False)
    try:
        version_avant = int(connexion.execute("PRAGMA user_version").fetchone()[0])
        actions = appliquer_migrations(connexion) if necessaire else []
        version_apres = int(connexion.execute("PRAGMA user_version").fetchone()[0])
        journal_mode = connexion.execute("PRAGMA journal_mode").fetchone()[0]
        tables = {
            nom: _table_existe(connexion, nom)
            for nom in TABLES_APPLICATION
        }
    finally:
        fermer_connexion(connexion)

    return {
        "chemin_bd": chemin_bd,
        "migration_necessaire": necessaire,
        "sauvegarde": chemin_sauvegarde,
        "actions": actions,
        "version_avant": version_avant,
        "version_apres": version_apres,
        "journal_mode": journal_mode,
        "tables_application": tables,
    }
