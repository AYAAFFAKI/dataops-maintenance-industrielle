"""Tests du dashboard : accès connecté, structure JSON et état vide propre."""

import sqlite3

import pytest

from app import create_app
from creer_utilisateur import creer_utilisateur
from tests.test_pipeline_principal import copier_projet

MOT_DE_PASSE = "MotDePasseDashboard123"
TABLES_VIDANGEES = ("pipeline_runs", "gold_qualite", "gold_alertes", "gold_sante_par_type")


def _application(tmp_path, vider=False):
    racine = copier_projet(tmp_path).racine
    chemin_bd = racine / "data" / "db" / "projet.db"
    if vider:
        connexion = sqlite3.connect(chemin_bd)
        try:
            for table in TABLES_VIDANGEES:
                connexion.execute(f"DELETE FROM {table}")
            connexion.commit()
        finally:
            connexion.close()
    creer_utilisateur("testeur_dashboard", MOT_DE_PASSE, "admin", chemin_bd=chemin_bd)
    return create_app({
        "TESTING": True,
        "SECRET_KEY": "d" * 64,
        "RACINE_PROJET": racine,
    })


def _client_connecte(app):
    client = app.test_client()
    reponse = client.post(
        "/connexion",
        data={"nom_utilisateur": "testeur_dashboard", "mot_de_passe": MOT_DE_PASSE},
    )
    assert reponse.status_code == 302
    return client


def test_dashboard_refuse_sans_session(tmp_path):
    app = _application(tmp_path)
    client = app.test_client()
    reponse = client.get("/dashboard")
    assert reponse.status_code == 302
    assert "/connexion" in reponse.headers["Location"]
    reponse = client.get("/api/dashboard")
    assert reponse.status_code == 401


def test_dashboard_page_et_structure_json(tmp_path):
    app = _application(tmp_path)
    client = _client_connecte(app)

    page = client.get("/dashboard")
    assert page.status_code == 200
    assert b"chart.min.js" in page.data
    assert b"js/dashboard.js" in page.data

    reponse = client.get("/api/dashboard")
    assert reponse.status_code == 200
    assert reponse.headers["Cache-Control"] == "no-store"
    donnees = reponse.get_json()

    cles_attendues = {
        "executions_par_statut",
        "lignes_par_jour",
        "rejets_par_categorie",
        "alertes_par_type",
        "sante_par_type",
        "duree_runs",
    }
    assert set(donnees) == cles_attendues

    # Les valeurs reflètent réellement les données de la copie.
    statuts = donnees["executions_par_statut"]
    assert sum(statuts["valeurs"]) == 56
    assert "succes" in statuts["labels"]

    lignes = donnees["lignes_par_jour"]
    assert lignes["labels"]
    assert len(lignes["labels"]) == len(lignes["valides"]) == len(lignes["rejetees"])
    assert sum(lignes["valides"]) > 0

    categories = donnees["rejets_par_categorie"]
    assert categories["labels"]
    assert sum(categories["valeurs"]) == 6
    assert "schema_drift" in categories["labels"]

    alertes = donnees["alertes_par_type"]
    assert alertes["labels"]
    assert all(valeur > 0 for valeur in alertes["valeurs"])

    sante = donnees["sante_par_type"]
    assert sorted(sante["labels"]) == ["H", "L", "M"]
    assert len(sante["normaux"]) == len(sante["a_surveiller"]) == 3

    durees = donnees["duree_runs"]
    assert len(durees["labels"]) == len(durees["valeurs"]) == len(durees["statuts"]) == len(durees["types"])
    assert all(valeur >= 0 for valeur in durees["valeurs"])


def test_dashboard_etat_vide_propre(tmp_path):
    app = _application(tmp_path, vider=True)
    client = _client_connecte(app)
    reponse = client.get("/api/dashboard")
    assert reponse.status_code == 200
    donnees = reponse.get_json()

    assert donnees["executions_par_statut"] == {"labels": [], "valeurs": []}
    assert donnees["lignes_par_jour"] == {"labels": [], "valides": [], "rejetees": []}
    assert donnees["rejets_par_categorie"] == {"labels": [], "valeurs": []}
    assert donnees["alertes_par_type"] == {"labels": [], "valeurs": []}
    assert donnees["sante_par_type"] == {"labels": [], "normaux": [], "a_surveiller": []}
    assert donnees["duree_runs"] == {"labels": [], "valeurs": [], "statuts": [], "types": []}
