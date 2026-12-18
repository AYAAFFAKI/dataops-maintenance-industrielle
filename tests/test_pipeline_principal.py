"""Tests d'intégration du pipeline principal sur copies temporaires complètes."""

import csv
import json
import shutil
import sqlite3
from pathlib import Path

import pytest

from pipelines.principal import (
    MODE_BACKFILL_DATES,
    MODE_BACKFILL_MANQUANTS,
    MODE_COMPLET,
    MODE_REPROCESS_CATEGORIE,
    MODE_REPROCESS_FICHIER,
    CheminsPipeline,
    executer_pipeline,
    lire_execution_pipeline,
    valider_parametres_mode,
)
from scripts.backfill_lib import lister_quarantaine
from scripts.chargement_incremental import charger_lot_incremental_sqlite
from scripts.ingestion_batch import calculer_sha256

RACINE_PROJET = Path(__file__).resolve().parent.parent


def copier_projet(tmp_path: Path) -> CheminsPipeline:
    """Copie toutes les données et la configuration, jamais la base de travail."""
    racine = tmp_path / "copie_projet"
    shutil.copytree(RACINE_PROJET / "data", racine / "data")
    shutil.copytree(RACINE_PROJET / "config", racine / "config")
    return CheminsPipeline(racine)


def compter(chemins: CheminsPipeline) -> dict:
    connexion = sqlite3.connect(chemins.db)
    try:
        resultat = {
            table: connexion.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in (
                "silver_lectures",
                "silver_machines",
                "gold_stats_journalieres",
                "gold_alertes",
                "registre_fichiers_charges",
                "gold_qualite",
            )
        }
        resultat["silver_api"] = connexion.execute(
            "SELECT COUNT(*) FROM silver_lectures WHERE source_donnee = 'API'"
        ).fetchone()[0]
        resultat["udi_distincts"] = connexion.execute(
            "SELECT COUNT(DISTINCT udi) FROM silver_lectures"
        ).fetchone()[0]
        return resultat
    finally:
        connexion.close()


def photo_gold_sans_horodatage(chemins: CheminsPipeline) -> list[tuple]:
    connexion = sqlite3.connect(chemins.db)
    try:
        return [
            tuple(row)[:-1]
            for row in connexion.execute(
                "SELECT * FROM gold_stats_journalieres ORDER BY date_jour"
            )
        ]
    finally:
        connexion.close()


def details_run(chemins: CheminsPipeline, run_id: str) -> tuple[dict, list[dict], dict]:
    etat = lire_execution_pipeline(chemins, run_id)
    assert etat is not None
    return etat["run"], etat["etapes"], json.loads(etat["run"]["details"])


def test_validation_parametres_modes_et_securite(tmp_path):
    chemins = copier_projet(tmp_path)
    quarantaine = chemins.quarantaine

    assert valider_parametres_mode(MODE_COMPLET, {}, dossier_quarantaine=quarantaine) == {}
    assert valider_parametres_mode(
        MODE_BACKFILL_DATES,
        {"date_debut": "2026-01-01", "date_fin": "2026-01-31"},
        dossier_quarantaine=quarantaine,
    ) == {"date_debut": "2026-01-01", "date_fin": "2026-01-31"}
    assert valider_parametres_mode(
        MODE_REPROCESS_CATEGORIE,
        {"categorie": "schema_drift"},
        dossier_quarantaine=quarantaine,
    ) == {"categorie": "schema_drift"}
    assert valider_parametres_mode(
        MODE_REPROCESS_FICHIER,
        {"nom_fichier": "*.csv"},
        dossier_quarantaine=quarantaine,
    ) == {"nom_fichier": "*.csv"}

    cas_invalides = [
        (MODE_COMPLET, {"inconnu": "x"}),
        (MODE_BACKFILL_DATES, {"date_debut": "2026-13-01", "date_fin": "2026-01-02"}),
        (MODE_BACKFILL_DATES, {"date_debut": "2026-01-03", "date_fin": "2026-01-02"}),
        (MODE_BACKFILL_DATES, {"date_debut": "2026-01-01"}),
        (MODE_REPROCESS_CATEGORIE, {"categorie": "categorie_inexistante"}),
        (MODE_REPROCESS_FICHIER, {"nom_fichier": "../valeurs_manquantes.csv"}),
        (MODE_REPROCESS_FICHIER, {"nom_fichier": "absent.csv"}),
        (MODE_REPROCESS_FICHIER, {"sha256": "zzzzzzzz"}),
        (MODE_REPROCESS_FICHIER, {}),
    ]
    for mode, params in cas_invalides:
        with pytest.raises(ValueError):
            valider_parametres_mode(mode, params, dossier_quarantaine=quarantaine)

    # Un rapport seul ne suffit pas : le fichier de données doit être présent.
    (quarantaine / "vide.csv").unlink()
    with pytest.raises(ValueError):
        valider_parametres_mode(
            MODE_REPROCESS_FICHIER,
            {"nom_fichier": "vide.csv"},
            dossier_quarantaine=quarantaine,
        )


def test_mode_complete_reussit_quarantaine_et_relance_idempotente(tmp_path):
    chemins = copier_projet(tmp_path)
    avant = compter(chemins)

    premier = executer_pipeline(
        MODE_COMPLET,
        {},
        chemins=chemins,
        utilisateur="admin_test",
        run_id="test_complet_premier",
    )
    assert premier["statut"] == "succes"
    assert list(premier["resultats"]) == ["landing", "bronze", "validation", "silver", "gold", "alertes"]

    validation = premier["resultats"]["validation"]
    assert validation["nb_fichiers_analyses"] == 9
    assert validation["nb_fichiers_valides"] == 3
    assert validation["nb_fichiers_invalides"] == 6
    assert validation["nb_releves_acceptes"] == 8000
    assert len(validation["bilan_qualite"]["quarantaine"]["fichiers"]) == 6

    run, etapes, details = details_run(chemins, "test_complet_premier")
    assert run["type_execution"] == MODE_COMPLET
    assert run["utilisateur"] == "admin_test"
    assert details["parametres"] == {}
    assert [e["nom_etape"] for e in etapes] == ["landing", "bronze", "validation", "silver", "gold", "alertes"]
    assert all(e["statut"] == "reussie" for e in etapes)

    apres_premier = compter(chemins)
    assert apres_premier["silver_lectures"] == avant["silver_lectures"] == 10000
    assert apres_premier["silver_api"] == 2000
    assert apres_premier["udi_distincts"] == 10000
    assert apres_premier["gold_stats_journalieres"] == 417
    assert apres_premier["gold_alertes"] == 1008
    assert apres_premier["registre_fichiers_charges"] == 7
    assert apres_premier["gold_qualite"] == avant["gold_qualite"] + 1

    connexion = sqlite3.connect(chemins.db)
    try:
        infos_premier = connexion.execute(
            "SELECT COUNT(*) FROM notifications WHERE niveau = 'info' AND run_id = ?",
            ("test_complet_premier",),
        ).fetchone()[0]
        alertes_notifiees = connexion.execute(
            "SELECT COUNT(*) FROM notifications WHERE niveau = 'alerte machine'"
        ).fetchone()[0]
    finally:
        connexion.close()
    assert infos_premier == 1
    assert alertes_notifiees == 0

    deuxieme = executer_pipeline(
        MODE_COMPLET,
        {},
        chemins=chemins,
        utilisateur="admin_test",
        run_id="test_complet_second",
    )
    assert deuxieme["statut"] == "succes"
    silver = deuxieme["resultats"]["silver"]
    assert silver["nb_releves_inseres"] == 0
    assert silver["nb_releves_mis_a_jour"] == 0
    assert silver["nb_fichiers_nouveaux"] == 0

    apres_second = compter(chemins)
    assert apres_second["silver_lectures"] == 10000
    assert apres_second["silver_api"] == 2000
    assert apres_second["udi_distincts"] == 10000
    assert apres_second["gold_stats_journalieres"] == 417
    assert apres_second["gold_alertes"] == 1008
    assert apres_second["registre_fichiers_charges"] == 7
    assert apres_second["gold_qualite"] == avant["gold_qualite"] + 2

    connexion = sqlite3.connect(chemins.db)
    try:
        infos_par_run = connexion.execute(
            "SELECT run_id, COUNT(*) FROM notifications WHERE niveau = 'info' GROUP BY run_id ORDER BY run_id"
        ).fetchall()
    finally:
        connexion.close()
    assert infos_par_run == [("test_complet_premier", 1), ("test_complet_second", 1)]


def test_mode_complete_ingere_un_nouveau_fichier_puis_relance_sans_doublon(tmp_path):
    chemins = copier_projet(tmp_path)
    connexion = sqlite3.connect(chemins.db)
    try:
        date_cible = connexion.execute(
            "SELECT date_jour FROM gold_stats_journalieres ORDER BY date_jour LIMIT 1"
        ).fetchone()[0]
    finally:
        connexion.close()

    lignes = [
        "UDI,Product ID,Type,Air temperature [K],Process temperature [K],Rotational speed [rpm],Torque [Nm],Tool wear [min],Machine failure,TWF,HDF,PWF,OSF,RNF,machine_id,date_mesure",
        f"10001,M14860,M,298.1,308.6,1551,42.8,0,0,0,0,0,0,0,M001,{date_cible} 00:00:00",
        f"10002,L47181,L,298.2,308.7,1408,46.3,3,0,0,0,0,0,0,M002,{date_cible} 01:00:00",
    ]
    (chemins.source / "nouveaux_releves.csv").write_text("\n".join(lignes) + "\n", encoding="utf-8")

    premier = executer_pipeline(
        MODE_COMPLET,
        {},
        chemins=chemins,
        run_id="test_ingestion_nouvelle_1",
    )
    assert premier["statut"] == "succes"
    assert premier["resultats"]["validation"]["nb_fichiers_analyses"] == 10
    assert premier["resultats"]["validation"]["nb_fichiers_valides"] == 4
    assert premier["resultats"]["validation"]["nb_releves_acceptes"] == 8002
    assert premier["resultats"]["silver"]["nb_fichiers_nouveaux"] == 1
    assert premier["resultats"]["silver"]["nb_releves_inseres"] == 2

    comptes1 = compter(chemins)
    assert comptes1["silver_lectures"] == 10002
    assert comptes1["silver_api"] == 2000
    assert comptes1["udi_distincts"] == 10002
    assert comptes1["registre_fichiers_charges"] == 8
    assert comptes1["gold_stats_journalieres"] == 417

    second = executer_pipeline(
        MODE_COMPLET,
        {},
        chemins=chemins,
        run_id="test_ingestion_nouvelle_2",
    )
    assert second["statut"] == "succes"
    assert second["resultats"]["silver"]["nb_fichiers_nouveaux"] == 0
    assert second["resultats"]["silver"]["nb_releves_inseres"] == 0
    assert second["resultats"]["silver"]["nb_releves_mis_a_jour"] == 0

    comptes2 = compter(chemins)
    assert comptes2["silver_lectures"] == 10002
    assert comptes2["udi_distincts"] == 10002
    assert comptes2["registre_fichiers_charges"] == 8


def test_mode_complete_erreur_technique_arrete_les_etapes_aval(tmp_path):
    chemins = copier_projet(tmp_path)
    chemins.contrat.unlink()

    resultat = executer_pipeline(
        MODE_COMPLET,
        {},
        chemins=chemins,
        run_id="test_complet_erreur",
    )
    assert resultat["statut"] == "echec"
    assert resultat["erreur"]["etape"] == "validation"

    _run, etapes, _details = details_run(chemins, "test_complet_erreur")
    statuts = {e["nom_etape"]: e["statut"] for e in etapes}
    assert statuts == {
        "landing": "reussie",
        "bronze": "reussie",
        "validation": "echouee",
        "silver": "ignoree",
        "gold": "ignoree",
        "alertes": "ignoree",
    }
    assert next(e for e in etapes if e["nom_etape"] == "validation")["tentative"] == 3

    connexion = sqlite3.connect(chemins.db)
    try:
        erreurs = connexion.execute(
            "SELECT cle_dedup, message FROM notifications WHERE niveau = 'erreur' AND run_id = ?",
            ("test_complet_erreur",),
        ).fetchall()
    finally:
        connexion.close()
    assert len(erreurs) == 1
    assert erreurs[0][0] == "erreur:test_complet_erreur:validation"
    assert "après 3 tentative(s)" in erreurs[0][1]


def test_backfill_dates_recalcule_la_plage_sans_ingestion_et_est_idempotent(tmp_path):
    chemins = copier_projet(tmp_path)
    connexion = sqlite3.connect(chemins.db)
    try:
        date_cible, nb_initial = connexion.execute(
            "SELECT date_jour, nb_releves FROM gold_stats_journalieres ORDER BY date_jour LIMIT 1"
        ).fetchone()
        connexion.execute(
            "UPDATE gold_stats_journalieres SET nb_releves = 0 WHERE date_jour = ?",
            (date_cible,),
        )
        connexion.commit()
    finally:
        connexion.close()

    params = {"date_debut": date_cible, "date_fin": date_cible}
    premier = executer_pipeline(
        MODE_BACKFILL_DATES,
        params,
        chemins=chemins,
        run_id="test_backfill_dates_1",
    )
    assert premier["statut"] == "succes"
    assert list(premier["resultats"]) == ["gold"]
    photo1 = photo_gold_sans_horodatage(chemins)

    connexion = sqlite3.connect(chemins.db)
    try:
        assert connexion.execute(
            "SELECT nb_releves FROM gold_stats_journalieres WHERE date_jour = ?",
            (date_cible,),
        ).fetchone()[0] == nb_initial
        assert connexion.execute("SELECT COUNT(*) FROM silver_lectures").fetchone()[0] == 10000
    finally:
        connexion.close()

    run, etapes, details = details_run(chemins, "test_backfill_dates_1")
    assert run["type_execution"] == MODE_BACKFILL_DATES
    assert details["parametres"] == params
    assert [e["nom_etape"] for e in etapes] == ["gold"]

    second = executer_pipeline(
        MODE_BACKFILL_DATES,
        params,
        chemins=chemins,
        run_id="test_backfill_dates_2",
    )
    assert second["statut"] == "succes"
    assert photo_gold_sans_horodatage(chemins) == photo1
    assert compter(chemins)["registre_fichiers_charges"] == 7


def test_backfill_manquants_ne_reingere_rien_et_est_idempotent(tmp_path):
    chemins = copier_projet(tmp_path)
    connexion = sqlite3.connect(chemins.db)
    try:
        date_cible = connexion.execute(
            "SELECT date_jour FROM gold_stats_journalieres ORDER BY date_jour LIMIT 1"
        ).fetchone()[0]
        connexion.execute("DELETE FROM gold_stats_journalieres WHERE date_jour = ?", (date_cible,))
        connexion.commit()
    finally:
        connexion.close()

    premier = executer_pipeline(
        MODE_BACKFILL_MANQUANTS,
        {},
        chemins=chemins,
        run_id="test_backfill_manquants_1",
    )
    assert premier["statut"] == "succes"
    assert premier["resultats"]["gold"]["nb_jours_manquants"] == 1
    photo1 = photo_gold_sans_horodatage(chemins)

    second = executer_pipeline(
        MODE_BACKFILL_MANQUANTS,
        {},
        chemins=chemins,
        run_id="test_backfill_manquants_2",
    )
    assert second["statut"] == "succes"
    assert second["resultats"]["gold"]["nb_jours_manquants"] == 0
    assert photo_gold_sans_horodatage(chemins) == photo1

    comptes = compter(chemins)
    assert comptes["silver_lectures"] == 10000
    assert comptes["silver_api"] == 2000
    assert comptes["registre_fichiers_charges"] == 7
    assert list(second["resultats"]) == ["gold"]


def test_reprocess_categorie_revalide_seulement_la_categorie_et_est_idempotent(tmp_path):
    chemins = copier_projet(tmp_path)
    attendus = [
        f for f in lister_quarantaine(chemins.quarantaine)
        if f["categorie"] == "schema_drift"
    ]
    assert attendus

    premier = executer_pipeline(
        MODE_REPROCESS_CATEGORIE,
        {"categorie": "schema_drift"},
        chemins=chemins,
        run_id="test_reprocess_categorie_1",
    )
    assert premier["statut"] == "succes"
    resultat1 = premier["resultats"]["validation"]
    assert resultat1["nb_selectionnes"] == len(attendus)
    assert {r["nom_fichier"] for r in resultat1["resultats"]} == {f["nom_fichier"] for f in attendus}
    assert all(r["categorie_avant"] == "schema_drift" for r in resultat1["resultats"])

    second = executer_pipeline(
        MODE_REPROCESS_CATEGORIE,
        {"categorie": "schema_drift"},
        chemins=chemins,
        run_id="test_reprocess_categorie_2",
    )
    resultat2 = second["resultats"]["validation"]
    assert second["statut"] == "succes"
    assert resultat2["nb_selectionnes"] == resultat1["nb_selectionnes"]
    assert resultat2["devenu_valide"] == resultat1["devenu_valide"]
    assert resultat2["toujours_invalide"] == resultat1["toujours_invalide"]
    assert compter(chemins)["silver_lectures"] == 10000


def test_reprocess_fichier_exact_et_prefixe_sha256(tmp_path):
    chemins = copier_projet(tmp_path)
    exact = executer_pipeline(
        MODE_REPROCESS_FICHIER,
        {"nom_fichier": "valeurs_manquantes.csv"},
        chemins=chemins,
        run_id="test_reprocess_fichier_nom",
    )
    assert exact["statut"] == "succes"
    assert exact["resultats"]["validation"]["nb_selectionnes"] == 1
    assert exact["resultats"]["validation"]["resultats"][0]["nom_fichier"] == "valeurs_manquantes.csv"

    fichier = next(
        f for f in lister_quarantaine(chemins.quarantaine)
        if f["nom_fichier"] == "valeurs_manquantes.csv"
    )
    par_sha = executer_pipeline(
        MODE_REPROCESS_FICHIER,
        {"sha256": fichier["sha256"][:12]},
        chemins=chemins,
        run_id="test_reprocess_fichier_sha",
    )
    assert par_sha["statut"] == "succes"
    assert par_sha["resultats"]["validation"]["nb_selectionnes"] == 1
    assert par_sha["resultats"]["validation"]["resultats"][0]["nom_fichier"] == "valeurs_manquantes.csv"

    with pytest.raises(ValueError):
        executer_pipeline(
            MODE_REPROCESS_FICHIER,
            {"nom_fichier": "../valeurs_manquantes.csv"},
            chemins=chemins,
            run_id="test_reprocess_interdit",
        )
    assert lire_execution_pipeline(chemins, "test_reprocess_interdit") is None


def test_hooks_de_timeout_incremental_entre_fichiers_et_lots(tmp_path):
    chemins = copier_projet(tmp_path)
    source = chemins.bronze_batch / "csv" / "releves.csv"
    cible = chemins.bronze_batch / "csv" / "test_hook_timeout.csv"
    with open(source, "r", encoding="utf-8", newline="") as fichier_source:
        lecteur = csv.reader(fichier_source)
        lignes = [next(lecteur)]
        for _ in range(501):
            lignes.append(next(lecteur))
    with open(cible, "w", encoding="utf-8", newline="") as fichier_cible:
        csv.writer(fichier_cible, lineterminator="\n").writerows(lignes)

    entree = {
        "nom_fichier": cible.name,
        "chemin_bronze": "data/bronze/batch/csv/test_hook_timeout.csv",
        "source": "CSV",
        "sha256": calculer_sha256(cible),
        "nb_releves": 501,
        "version_contrat": "1.0.0",
        "statut_validation": "valide",
    }
    plan = {
        "chemin_manifeste": None,
        "version_contrat": "1.0.0",
        "nb_fichiers_examines": 1,
        "nb_fichiers_nouveaux": 1,
        "nb_fichiers_modifies": 0,
        "nb_fichiers_deja_charges": 0,
        "fichiers_a_charger": [entree],
        "fichiers_deja_charges": [],
    }
    appels_fichiers = []
    appels_lots = []
    resultat = charger_lot_incremental_sqlite(
        plan,
        chemin_bd=chemins.db,
        chemin_contrat=chemins.contrat,
        chemin_regles=chemins.regles,
        dossier_racine=chemins.racine,
        run_id="test_hooks_incrementaux",
        avant_fichier=appels_fichiers.append,
        avant_lot=appels_lots.append,
        taille_lot_controle=500,
    )

    assert len(appels_fichiers) == 1
    assert appels_lots == [500]
    assert resultat["nb_releves_lus"] == 501
    assert resultat["nb_releves_inseres"] == 0
    assert resultat["nb_releves_mis_a_jour"] == 0
