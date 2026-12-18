"""Tests de l'orchestrateur maison : retry, timeout, états et verrou."""

import json
import sqlite3
import threading
import time

import pytest

from app.database import fermer_connexion, initialiser_base_application, ouvrir_connexion, transaction
from app.executeur import (
    DefinitionEtape,
    RunDejaActif,
    TimeoutEtape,
    demarrer_run_arriere_plan,
    executer_run,
    lire_run_et_etapes,
    run_actif,
)


@pytest.fixture
def chemin_bd(tmp_path):
    """Prépare une base SQLite temporaire migrée pour chaque test."""
    chemin = tmp_path / "projet.db"
    initialiser_base_application(chemin)
    return chemin


def _table_ecritures(chemin_bd):
    connexion = ouvrir_connexion(chemin_bd)
    try:
        with transaction(connexion):
            connexion.execute("CREATE TABLE IF NOT EXISTS ecritures_test (valeur TEXT PRIMARY KEY)")
    finally:
        fermer_connexion(connexion)


def _valeurs_ecritures(chemin_bd):
    connexion = sqlite3.connect(chemin_bd)
    try:
        return {r[0] for r in connexion.execute("SELECT valeur FROM ecritures_test")}
    finally:
        connexion.close()


def test_retry_backoff_exponentiel_puis_reussite(chemin_bd):
    appels = {"nombre": 0}
    pauses = []

    def instable(contexte):
        appels["nombre"] += 1
        contexte.journaler("appel de la fonction", numero=appels["nombre"])
        if appels["nombre"] < 3:
            raise RuntimeError(f"panne volontaire {appels['nombre']}")
        return {"lignes_traitees": 7, "details": {"fichiers": 1}}

    resultat = executer_run(
        [DefinitionEtape("instable", 1, instable, max_tentatives=3, delai_initial_s=0.1, timeout_s=1)],
        chemin_bd=chemin_bd,
        type_execution="test_retry",
        utilisateur="admin_test",
        pause=pauses.append,
    )

    assert resultat["statut"] == "succes"
    assert appels["nombre"] == 3
    assert pauses == pytest.approx([0.1, 0.2])

    etat = lire_run_et_etapes(chemin_bd, resultat["run_id"])
    assert etat["run"]["statut"] == "succes"
    assert etat["run"]["utilisateur"] == "admin_test"
    assert etat["run"]["nb_lignes"] == 7
    assert etat["run"]["sla_respecte"] == 1
    etape = etat["etapes"][0]
    assert etape["statut"] == "reussie"
    assert etape["tentative"] == 3
    assert etape["lignes_traitees"] == 7
    journal = json.loads(etape["logs"])
    assert any("panne volontaire 1" in e.get("erreur", "") for e in journal)
    assert any(e.get("message") == "étape terminée" for e in journal)


def test_etapes_suivantes_ignorees_apres_echec_definitif(chemin_bd):
    appels_suivante = []

    def echoue(contexte):
        raise RuntimeError("échec définitif volontaire")

    def suivante(contexte):
        appels_suivante.append(True)
        return {}

    resultat = executer_run(
        [
            DefinitionEtape("premiere", 1, echoue, max_tentatives=1, timeout_s=1),
            DefinitionEtape("suivante", 2, suivante, max_tentatives=1, timeout_s=1),
        ],
        chemin_bd=chemin_bd,
        type_execution="test_ignore",
        pause=lambda _: None,
    )

    assert resultat["statut"] == "echec"
    assert appels_suivante == []
    etat = lire_run_et_etapes(chemin_bd, resultat["run_id"])
    assert etat["run"]["statut"] == "echec"
    assert [e["statut"] for e in etat["etapes"]] == ["echouee", "ignoree"]
    assert "premiere" in etat["etapes"][1]["message_erreur"]


def test_timeout_cooperatif_marque_etape_echouee(chemin_bd):
    def trop_lente(contexte):
        contexte.verifier_timeout()
        time.sleep(0.05)
        contexte.verifier_timeout()
        return {"lignes_traitees": 1}

    resultat = executer_run(
        [DefinitionEtape("lente", 1, trop_lente, max_tentatives=1, timeout_s=0.01)],
        chemin_bd=chemin_bd,
        type_execution="test_timeout",
        pause=lambda _: None,
    )

    assert resultat["statut"] == "echec"
    assert resultat["erreur"]["timeout"] is True
    etat = lire_run_et_etapes(chemin_bd, resultat["run_id"])
    assert etat["etapes"][0]["statut"] == "echouee"
    assert "Timeout coopératif" in etat["etapes"][0]["message_erreur"]


def test_timeout_ne_produit_aucune_ecriture_tardive(chemin_bd):
    _table_ecritures(chemin_bd)

    def ecriture_partielle(contexte):
        connexion = ouvrir_connexion(contexte.chemin_bd)
        try:
            with transaction(connexion):
                connexion.execute("INSERT INTO ecritures_test (valeur) VALUES (?)", ("avant_timeout",))
            time.sleep(0.05)
            contexte.verifier_timeout()
            with transaction(connexion):
                connexion.execute("INSERT INTO ecritures_test (valeur) VALUES (?)", ("apres_timeout",))
        finally:
            fermer_connexion(connexion)
        return {}

    resultat = executer_run(
        [DefinitionEtape("partielle", 1, ecriture_partielle, max_tentatives=1, timeout_s=0.01)],
        chemin_bd=chemin_bd,
        type_execution="test_timeout_ecriture",
        pause=lambda _: None,
    )

    assert resultat["statut"] == "echec"
    assert resultat["erreur"]["timeout"] is True
    time.sleep(0.1)
    assert _valeurs_ecritures(chemin_bd) == {"avant_timeout"}


def test_notification_erreur_unique_seulement_apres_derniere_tentative(chemin_bd):
    notifications = []
    pauses = []

    def toujours_en_erreur(contexte):
        raise TimeoutEtape("timeout volontaire")

    resultat = executer_run(
        [DefinitionEtape("en_erreur", 1, toujours_en_erreur, max_tentatives=3, delai_initial_s=0.2, timeout_s=1)],
        chemin_bd=chemin_bd,
        type_execution="test_notification",
        notifier_erreur=notifications.append,
        pause=pauses.append,
    )

    assert resultat["statut"] == "echec"
    assert pauses == pytest.approx([0.2, 0.4])
    assert len(notifications) == 1
    notification = notifications[0]
    assert notification["nom_etape"] == "en_erreur"
    assert notification["tentatives"] == 3
    assert notification["timeout"] is True
    assert notification["run_id"] == resultat["run_id"]


def test_statut_quarantaine_est_un_resultat_metier_qui_ne_bloque_pas_la_suite(chemin_bd):
    suite_appelee = []

    def validation_partielle(contexte):
        contexte.ajouter_lignes(3)
        return {"statut": "quarantaine", "details": {"fichiers_rejetes": 1}}

    def transformation(contexte):
        suite_appelee.append(True)
        return {"lignes_traitees": 2}

    resultat = executer_run(
        [
            DefinitionEtape("validation", 1, validation_partielle, max_tentatives=1, timeout_s=1),
            DefinitionEtape("transformation", 2, transformation, max_tentatives=1, timeout_s=1),
        ],
        chemin_bd=chemin_bd,
        type_execution="test_quarantaine",
        pause=lambda _: None,
    )

    assert resultat["statut"] == "succes"
    assert suite_appelee == [True]
    etat = lire_run_et_etapes(chemin_bd, resultat["run_id"])
    assert [e["statut"] for e in etat["etapes"]] == ["quarantaine", "reussie"]
    assert etat["etapes"][0]["lignes_traitees"] == 3


def test_depassement_sla_marque_le_run_succes_hors_sla(chemin_bd):
    def courte_mais_trop_lente(contexte):
        time.sleep(0.02)
        return {"lignes_traitees": 1}

    resultat = executer_run(
        [DefinitionEtape("courte", 1, courte_mais_trop_lente, max_tentatives=1, timeout_s=1)],
        chemin_bd=chemin_bd,
        type_execution="test_sla",
        sla_s=0.001,
        pause=lambda _: None,
    )

    assert resultat["statut"] == "succes_hors_sla"
    assert resultat["sla_respecte"] is False
    etat = lire_run_et_etapes(chemin_bd, resultat["run_id"])
    assert etat["run"]["statut"] == "succes_hors_sla"
    assert etat["run"]["sla_respecte"] == 0


def test_un_second_run_est_refuse_pendant_un_run_actif(chemin_bd):
    entree = threading.Event()
    continuer = threading.Event()

    def bloquee(contexte):
        entree.set()
        while not continuer.wait(0.005):
            contexte.verifier_timeout()
        return {"lignes_traitees": 0}

    run_id, thread = demarrer_run_arriere_plan(
        [DefinitionEtape("bloquee", 1, bloquee, max_tentatives=1, timeout_s=5)],
        chemin_bd=chemin_bd,
        type_execution="test_verrou",
    )
    assert entree.wait(1)
    assert run_actif() == run_id

    with pytest.raises(RunDejaActif):
        executer_run(
            [DefinitionEtape("interdite", 1, lambda contexte: {}, max_tentatives=1, timeout_s=1)],
            chemin_bd=chemin_bd,
            type_execution="test_conflit",
            pause=lambda _: None,
        )

    continuer.set()
    thread.join(2)
    assert not thread.is_alive()
    assert not hasattr(thread, "erreur_execution")
    assert run_actif() is None
    assert thread.resultat_execution["statut"] == "succes"
    assert lire_run_et_etapes(chemin_bd, run_id)["run"]["statut"] == "succes"
