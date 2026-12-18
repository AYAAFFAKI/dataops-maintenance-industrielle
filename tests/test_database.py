"""Tests des migrations applicatives et de l'accès SQLite centralisé."""

import sqlite3

import pytest

from app.database import (
    fermer_connexion,
    initialiser_base_application,
    ouvrir_connexion,
    transaction,
)
from scripts.base_donnees import initialiser_base
from scripts.dataops_lib import creer_tables_dataops


def _creer_base_ancienne(chemin_bd):
    """Crée une base temporaire représentative de l'ancien schéma."""
    initialiser_base(chemin_bd)
    connexion = sqlite3.connect(chemin_bd)
    try:
        creer_tables_dataops(connexion)
        with connexion:
            connexion.execute(
                "INSERT INTO silver_machines "
                "(machine_id, nom_machine, atelier, emplacement, date_mise_service, "
                "source_donnee, fichier_source, sha256_source, date_chargement) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("M001", "Machine test", "Atelier", "Ligne 1", "2020-01-01",
                 "SQL", "referentiel.csv", "sha", "2025-01-01 00:00:00"),
            )
            connexion.execute(
                "INSERT INTO pipeline_runs "
                "(run_id, dag_id, date_debut, statut, nb_lignes, details) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                ("run-ancien", "pipeline_projet", "2025-01-01T00:00:00+00:00",
                 "succes", 1, "{}"),
            )
            connexion.execute(
                "CREATE TABLE checkpoint_stream ("
                "lot_id TEXT PRIMARY KEY, flux_id TEXT NOT NULL, sha256_lot TEXT NOT NULL, "
                "statut TEXT NOT NULL, nb_lignes INTEGER NOT NULL, udi_min INTEGER, "
                "udi_max INTEGER, run_id TEXT, date_traitement TEXT NOT NULL)"
            )
            connexion.execute("PRAGMA user_version = 0")
    finally:
        connexion.close()


def test_migration_preserve_donnees_supprime_checkpoint_et_est_idempotente(tmp_path):
    chemin_bd = tmp_path / "projet.db"
    _creer_base_ancienne(chemin_bd)

    resultat = initialiser_base_application(chemin_bd)

    assert resultat["migration_necessaire"] is True
    assert resultat["sauvegarde"] is not None and resultat["sauvegarde"].is_file()
    assert resultat["version_apres"] == 1
    assert resultat["journal_mode"] == "wal"
    assert all(resultat["tables_application"].values())

    connexion = sqlite3.connect(chemin_bd)
    try:
        machine = connexion.execute(
            "SELECT nom_machine FROM silver_machines WHERE machine_id = 'M001'"
        ).fetchone()
        run = connexion.execute(
            "SELECT statut, nb_lignes FROM pipeline_runs WHERE run_id = 'run-ancien'"
        ).fetchone()
        tables = {r[0] for r in connexion.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        colonnes_runs = {r[1] for r in connexion.execute("PRAGMA table_info(pipeline_runs)")}
    finally:
        connexion.close()

    assert machine == ("Machine test",)
    assert run == ("succes", 1)
    assert "checkpoint_stream" not in tables
    assert {"type_execution", "utilisateur", "sla_respecte"} <= colonnes_runs

    nb_sauvegardes = len(list(tmp_path.glob("projet.sauvegarde_*.db")))
    second = initialiser_base_application(chemin_bd)
    assert second["migration_necessaire"] is False
    assert second["sauvegarde"] is None
    assert len(list(tmp_path.glob("projet.sauvegarde_*.db"))) == nb_sauvegardes


def test_connexion_pragmas_et_transaction_rollback(tmp_path):
    chemin_bd = tmp_path / "projet.db"
    initialiser_base_application(chemin_bd)

    connexion = ouvrir_connexion(chemin_bd)
    try:
        assert connexion.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert connexion.execute("PRAGMA journal_mode").fetchone()[0] == "wal"

        with transaction(connexion):
            connexion.execute(
                "INSERT INTO utilisateurs (nom, hash_mot_de_passe, role, cree_le) "
                "VALUES (?, ?, ?, ?)",
                ("admin_test", "hash", "admin", "2025-01-01T00:00:00+00:00"),
            )
        with pytest.raises(sqlite3.IntegrityError):
            with transaction(connexion):
                connexion.execute(
                    "INSERT INTO utilisateurs (nom, hash_mot_de_passe, role, cree_le) "
                    "VALUES (?, ?, ?, ?)",
                    ("admin_test", "autre", "lecteur", "2025-01-01T00:00:01+00:00"),
                )
        total = connexion.execute(
            "SELECT COUNT(*) FROM utilisateurs WHERE nom = 'admin_test'"
        ).fetchone()[0]
        assert total == 1
    finally:
        fermer_connexion(connexion)
