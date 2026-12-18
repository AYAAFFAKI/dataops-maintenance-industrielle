"""Tests des notifications internes : déduplication, unicité et lecture."""

import sqlite3

import pytest

from app.database import initialiser_base_application
from app.executeur import DefinitionEtape, executer_run
from app.notifications import (
    compter_notifications_non_lues,
    lister_notifications,
    marquer_notification_lue,
    notifier_alertes_actives,
    notifier_erreur_etape,
    notifier_quarantaine_run,
)


@pytest.fixture
def chemin_bd(tmp_path):
    """Prépare une base applicative temporaire complète."""
    chemin = tmp_path / "projet.db"
    initialiser_base_application(chemin)
    return chemin


def _executer_sql(chemin_bd, sql, parametres=()):
    connexion = sqlite3.connect(chemin_bd)
    try:
        with connexion:
            return connexion.execute(sql, parametres)
    finally:
        connexion.close()


def _lignes(chemin_bd, sql, parametres=()):
    connexion = sqlite3.connect(chemin_bd)
    connexion.row_factory = sqlite3.Row
    try:
        return [dict(ligne) for ligne in connexion.execute(sql, parametres).fetchall()]
    finally:
        connexion.close()


def _inserer_alerte(chemin_bd, alerte_id, udi, etat="ACTIVE"):
    connexion = sqlite3.connect(chemin_bd)
    try:
        with connexion:
            connexion.execute(
                """
                INSERT INTO gold_alertes (
                    alerte_id, udi, machine_id, nom_machine, atelier, emplacement,
                    date_mesure, type_produit, risque_thermique, risque_puissance,
                    risque_surcharge, risque_usure, nombre_risques, motifs_risque,
                    statut_sante, version_regles, date_creation_alerte,
                    date_actualisation, etat_alerte
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    alerte_id,
                    udi,
                    "M001",
                    "Machine test",
                    "Atelier A",
                    "Ligne 1",
                    "2026-01-01 00:00:00",
                    "M",
                    0,
                    0,
                    0,
                    1,
                    1,
                    "usure_outil",
                    "A_SURVEILLER",
                    "1.0.0",
                    "2026-01-01T00:00:00+00:00",
                    "2026-01-01T00:00:00+00:00",
                    etat,
                ),
            )
    finally:
        connexion.close()


def test_notification_erreur_unique_apres_echec_definitif(chemin_bd):
    def en_echec(contexte):
        raise RuntimeError("panne volontaire")

    resultat = executer_run(
        [DefinitionEtape("etape_test", 1, en_echec, max_tentatives=3, delai_initial_s=0, timeout_s=5)],
        chemin_bd=chemin_bd,
        type_execution="test_notifications",
        notifier_erreur=lambda evenement: notifier_erreur_etape(evenement, chemin_bd=chemin_bd),
        pause=lambda _: None,
    )

    assert resultat["statut"] == "echec"
    notifications = _lignes(chemin_bd, "SELECT * FROM notifications")
    assert len(notifications) == 1
    assert notifications[0]["niveau"] == "erreur"
    assert notifications[0]["run_id"] == resultat["run_id"]
    assert notifications[0]["cle_dedup"] == "erreur:" + resultat["run_id"] + ":etape_test"
    assert "après 3 tentative(s)" in notifications[0]["message"]


def test_alerte_active_notifiee_une_seule_fois_et_baseline_respectee(chemin_bd):
    _inserer_alerte(chemin_bd, "ALT-TEST-001", 9101)
    _inserer_alerte(chemin_bd, "ALT-TEST-002", 9102)
    _inserer_alerte(chemin_bd, "ALT-TEST-003", 9103, etat="RESOLUE")
    _executer_sql(
        chemin_bd,
        "INSERT INTO alertes_envoyees (alerte_id, date_envoi) VALUES (?, ?)",
        ("ALT-TEST-001", "2026-01-01T00:00:00+00:00"),
    )

    premier = notifier_alertes_actives(chemin_bd, run_id="run-alertes")
    assert premier["nb_alertes_candidates"] == 1
    assert premier["nb_notifications_creees"] == 1
    assert premier["alertes_creees"] == ["ALT-TEST-002"]

    second = notifier_alertes_actives(chemin_bd, run_id="run-alertes-2")
    assert second["nb_alertes_candidates"] == 0
    assert second["nb_notifications_creees"] == 0

    notifications = _lignes(
        chemin_bd,
        "SELECT * FROM notifications WHERE niveau = ?",
        ("alerte machine",),
    )
    assert len(notifications) == 1
    assert notifications[0]["alerte_id"] == "ALT-TEST-002"
    assert notifications[0]["cle_dedup"] == "alerte_machine:ALT-TEST-002"
    envoyees = _lignes(chemin_bd, "SELECT alerte_id FROM alertes_envoyees ORDER BY alerte_id")
    assert [ligne["alerte_id"] for ligne in envoyees] == ["ALT-TEST-001", "ALT-TEST-002"]


def test_notification_info_quarantaine_unique_par_run(chemin_bd):
    fichiers = [
        {"nom_fichier": "invalide_a.csv"},
        {"nom_fichier": "invalide_b.json"},
    ]
    premier = notifier_quarantaine_run("run-quarantaine", fichiers, chemin_bd=chemin_bd)
    doublon = notifier_quarantaine_run("run-quarantaine", fichiers, chemin_bd=chemin_bd)
    autre_run = notifier_quarantaine_run("run-quarantaine-2", fichiers, chemin_bd=chemin_bd)
    vide = notifier_quarantaine_run("run-vide", [], chemin_bd=chemin_bd)

    assert premier["cree"] is True
    assert doublon["cree"] is False
    assert autre_run["cree"] is True
    assert vide["cree"] is False

    notifications = _lignes(
        chemin_bd,
        "SELECT * FROM notifications WHERE niveau = ? ORDER BY run_id",
        ("info",),
    )
    assert len(notifications) == 2
    assert notifications[0]["run_id"] == "run-quarantaine"
    assert notifications[0]["cle_dedup"] == "quarantaine:run-quarantaine"
    assert "2 fichier(s)" in notifications[0]["message"]
    assert "invalide_a.csv" in notifications[0]["message"]


def test_liste_triee_nombre_non_lues_et_marquage_comme_lu(chemin_bd):
    for run_id in ("run-1", "run-2"):
        notifier_erreur_etape(
            {
                "run_id": run_id,
                "nom_etape": "validation",
                "type_execution": "complete",
                "tentatives": 1,
                "message": "erreur de test",
            },
            chemin_bd=chemin_bd,
        )

    assert compter_notifications_non_lues(chemin_bd) == 2
    notifications = lister_notifications(chemin_bd)
    assert len(notifications) == 2
    assert notifications[0]["run_id"] == "run-2"
    assert notifications[1]["run_id"] == "run-1"

    cible = notifications[0]
    assert marquer_notification_lue(cible["id_notification"], chemin_bd) is True
    assert compter_notifications_non_lues(chemin_bd) == 1
    assert marquer_notification_lue(cible["id_notification"], chemin_bd) is False

    non_lues = lister_notifications(chemin_bd, inclure_lues=False)
    assert len(non_lues) == 1
    assert non_lues[0]["run_id"] == "run-1"
    relue = _lignes(
        chemin_bd,
        "SELECT lue, date_lecture FROM notifications WHERE id_notification = ?",
        (cible["id_notification"],),
    )[0]
    assert relue["lue"] == 1
    assert relue["date_lecture"] is not None


def test_validation_parametres_lecture_notifications(chemin_bd):
    with pytest.raises(ValueError):
        lister_notifications(chemin_bd, limite=0)
    with pytest.raises(ValueError):
        lister_notifications(chemin_bd, limite=501)
    with pytest.raises(ValueError):
        lister_notifications(chemin_bd, decalage=-1)
    with pytest.raises(ValueError):
        marquer_notification_lue(0, chemin_bd)
    with pytest.raises(ValueError):
        notifier_erreur_etape({"run_id": "", "nom_etape": "x"}, chemin_bd=chemin_bd)
