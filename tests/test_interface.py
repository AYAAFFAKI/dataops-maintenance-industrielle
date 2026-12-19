"""Tests des pages et de l'API JSON du jalon 8, sur copies temporaires."""

import json
import sqlite3
import time
from pathlib import Path

import pytest

from app import create_app
from app.donnees import ouvrir_connexion_lecture
from creer_utilisateur import creer_utilisateur
from tests.test_pipeline_principal import copier_projet

MOT_DE_PASSE = "MotDePasseInterface123"
PAGES = ["/lancer", "/executions", "/donnees", "/notifications", "/dashboard"]
API_LECTURE = [
    "/api/runs",
    "/api/notifications",
    "/api/donnees",
    "/api/donnees/silver_machines",
]


@pytest.fixture(scope="module")
def application(tmp_path_factory):
    """Application adossée à une copie temporaire complète du projet."""
    racine = copier_projet(tmp_path_factory.mktemp("interface")).racine
    chemin_bd = racine / "data" / "db" / "projet.db"
    creer_utilisateur("testeur_interface", MOT_DE_PASSE, "admin", chemin_bd=chemin_bd)
    app = create_app({
        "TESTING": True,
        "SECRET_KEY": "i" * 64,
        "RACINE_PROJET": racine,
    })
    app.chemin_bd_test = chemin_bd
    return app


@pytest.fixture
def client(application):
    return application.test_client()


@pytest.fixture
def client_connecte(client):
    reponse = client.post(
        "/connexion",
        data={"nom_utilisateur": "testeur_interface", "mot_de_passe": MOT_DE_PASSE},
    )
    assert reponse.status_code == 302
    return client


def _sql(chemin_bd, sql, parametres=()):
    connexion = sqlite3.connect(chemin_bd)
    connexion.row_factory = sqlite3.Row
    try:
        return [dict(ligne) for ligne in connexion.execute(sql, parametres).fetchall()]
    finally:
        connexion.close()


# ------------------------------------------------------------------
# Accès sans session
# ------------------------------------------------------------------

def test_pages_refusees_sans_session(client):
    for page in PAGES + ["/"]:
        reponse = client.get(page)
        assert reponse.status_code == 302, page
        assert "/connexion" in reponse.headers["Location"]


def test_api_refusee_sans_session(client):
    for url in API_LECTURE:
        reponse = client.get(url)
        assert reponse.status_code == 401, url
        assert reponse.get_json()["erreur"] == "authentification requise"
    reponse = client.post("/api/runs", json={"mode": "complete", "parametres": {}})
    assert reponse.status_code == 401
    reponse = client.post("/api/notifications/1/lu", json={})
    assert reponse.status_code == 401


# ------------------------------------------------------------------
# Pages accessibles une fois connecté
# ------------------------------------------------------------------

def test_pages_accessibles_connecte(client_connecte):
    for page in PAGES:
        reponse = client_connecte.get(page)
        assert reponse.status_code == 200, page
        corps = reponse.data.lower()
        assert b"<style" not in corps
        # Les seuls scripts autorisés sont des fichiers externes.
        for morceau in corps.split(b"<script")[1:]:
            assert morceau.lstrip().startswith(b" src=") or morceau.lstrip().startswith(b"src="), page


def test_menu_lateral_francais_avec_utilisateur(client_connecte):
    corps = client_connecte.get("/lancer").data.decode("utf-8")
    for texte in ("Lancer", "Exécutions", "Données", "Notifications", "Dashboard", "testeur_interface", "déconnecter"):
        assert texte in corps


# ------------------------------------------------------------------
# Structures JSON
# ------------------------------------------------------------------

def test_structure_json_runs_notifications_donnees(client_connecte):
    runs = client_connecte.get("/api/runs").get_json()
    assert "runs" in runs and "run_actif" in runs
    assert isinstance(runs["runs"], list)
    if runs["runs"]:
        run = runs["runs"][0]
        for cle in ("run_id", "statut", "date_debut", "duree_s", "sla_respecte"):
            assert cle in run
    assert client_connecte.get("/api/runs").headers["Cache-Control"] == "no-store"

    notifications = client_connecte.get("/api/notifications").get_json()
    assert "notifications" in notifications and "non_lues" in notifications

    jeux = client_connecte.get("/api/donnees").get_json()["jeux"]
    cles = {jeu["cle"] for jeu in jeux}
    assert cles == {
        "silver_lectures",
        "silver_machines",
        "gold_stats_journalieres",
        "gold_alertes",
        "gold_qualite",
        "quarantaine",
        "registre_fichiers_charges",
    }
    for jeu in jeux:
        assert jeu["libelle"] and isinstance(jeu["colonnes"], list) and isinstance(jeu["filtres"], list)

    detail = client_connecte.get("/api/runs/run-inexistant")
    assert detail.status_code == 404


def test_structure_json_donnees_sql_et_quarantaine(client_connecte):
    donnees = client_connecte.get("/api/donnees/silver_machines").get_json()
    assert donnees["jeu"] == "silver_machines"
    assert donnees["total"] == 20
    assert len(donnees["lignes"]) == 20
    assert {"machine_id", "nom_machine", "atelier"} <= set(donnees["lignes"][0])
    types = {c["nom"]: c["type"] for c in donnees["colonnes"]}
    assert types["machine_id"] == "identifiant"

    alertes = client_connecte.get("/api/donnees/gold_alertes?statut=ACTIVE").get_json()
    assert alertes["total"] > 0
    assert all(ligne["etat_alerte"] == "ACTIVE" for ligne in alertes["lignes"])

    quarantaine = client_connecte.get("/api/donnees/quarantaine").get_json()
    assert quarantaine["total"] > 0
    ligne = quarantaine["lignes"][0]
    assert {"nom_fichier", "categorie", "sha256", "cause"} <= set(ligne)
    assert ligne["cause"]

    quarantaine_filtree = client_connecte.get("/api/donnees/quarantaine?categorie=schema_drift").get_json()
    assert all(l["categorie"] == "schema_drift" for l in quarantaine_filtree["lignes"])
    assert quarantaine_filtree["total"] < quarantaine["total"] or quarantaine_filtree["total"] == quarantaine["total"]

    registre = client_connecte.get("/api/donnees/registre_fichiers_charges").get_json()
    assert registre["total"] == 7


# ------------------------------------------------------------------
# Jeu inconnu, pagination bornée, listes blanches, lecture seule
# ------------------------------------------------------------------

def test_jeu_inconnu_est_refuse(client_connecte):
    reponse = client_connecte.get("/api/donnees/table_inexistante")
    assert reponse.status_code == 404
    assert "inconnu" in reponse.get_json()["erreur"]


def test_pagination_est_bornee(client_connecte):
    donnees = client_connecte.get("/api/donnees/silver_lectures?taille=99999").get_json()
    assert donnees["taille"] == 200
    assert len(donnees["lignes"]) == 200
    assert donnees["total"] == 10000

    donnees = client_connecte.get("/api/donnees/silver_lectures?taille=0&page=-3").get_json()
    assert donnees["taille"] == 1
    assert donnees["page"] == 1

    reponse = client_connecte.get("/api/donnees/silver_lectures?page=abc")
    assert reponse.status_code == 400


def test_tri_et_filtre_hors_liste_blanche_sont_refuses(client_connecte):
    reponse = client_connecte.get("/api/donnees/silver_lectures?tri=sqlite_master")
    assert reponse.status_code == 400
    assert "liste blanche" in reponse.get_json()["erreur"]

    reponse = client_connecte.get("/api/donnees/silver_lectures?tri=udi&sens=DROP")
    assert reponse.status_code == 400

    reponse = client_connecte.get("/api/donnees/silver_lectures?colonne_inventee=x")
    assert reponse.status_code == 400
    assert "liste blanche" in reponse.get_json()["erreur"]

    reponse = client_connecte.get("/api/donnees/quarantaine?filtre_invente=x")
    assert reponse.status_code == 400

    # Un tri et des filtres légitimes, eux, sont acceptés.
    reponse = client_connecte.get("/api/donnees/silver_lectures?tri=date_mesure&sens=asc&machine=M001&type=L")
    assert reponse.status_code == 200
    donnees = reponse.get_json()
    assert all(l["machine_id"] == "M001" and l["type_produit"] == "L" for l in donnees["lignes"])


def test_connexion_donnees_est_strictement_en_lecture(application):
    connexion = ouvrir_connexion_lecture(application.chemin_bd_test)
    try:
        with pytest.raises(sqlite3.OperationalError):
            connexion.execute("INSERT INTO silver_machines (machine_id) VALUES ('X')")
    finally:
        connexion.close()


# ------------------------------------------------------------------
# Marquage des notifications comme lues
# ------------------------------------------------------------------

def test_marquage_notification_comme_lue(application, client_connecte):
    chemin_bd = application.chemin_bd_test
    connexion = sqlite3.connect(chemin_bd)
    try:
        curseur = connexion.execute(
            """
            INSERT INTO notifications (niveau, titre, message, cle_dedup, lue, date_creation)
            VALUES ('info', 'Test interface', 'message de test', 'test:interface', 0, '2026-01-01T00:00:00+00:00')
            """
        )
        connexion.commit()
        id_notification = curseur.lastrowid
    finally:
        connexion.close()

    avant = client_connecte.get("/api/notifications").get_json()["non_lues"]
    assert avant >= 1

    reponse = client_connecte.post(f"/api/notifications/{id_notification}/lu", json={})
    assert reponse.status_code == 200
    donnees = reponse.get_json()
    assert donnees["ok"] is True
    assert donnees["modifiee"] is True
    assert donnees["non_lues"] == avant - 1

    # Le marquage est idempotent : une notification déjà lue ne change plus rien.
    reponse = client_connecte.post(f"/api/notifications/{id_notification}/lu", json={})
    assert reponse.get_json()["modifiee"] is False
    assert reponse.get_json()["non_lues"] == avant - 1

    lignes = _sql(chemin_bd, "SELECT lue, date_lecture FROM notifications WHERE id_notification = ?", (id_notification,))
    assert lignes[0]["lue"] == 1
    assert lignes[0]["date_lecture"]


# ------------------------------------------------------------------
# Absence de code en ligne dans les gabarits
# ------------------------------------------------------------------

def test_aucun_code_en_ligne_dans_les_gabarits():
    dossier = Path(__file__).resolve().parent.parent / "app" / "templates"
    gabarits = list(dossier.glob("*.html"))
    assert gabarits, "aucun gabarit trouvé"
    for gabarit in gabarits:
        texte = gabarit.read_text(encoding="utf-8").lower()
        assert "<style" not in texte, gabarit.name
        assert " style=" not in texte, gabarit.name
        for morceau in texte.split("<script")[1:]:
            assert morceau.lstrip().startswith(" src=") or morceau.lstrip().startswith("src="), gabarit.name


# ------------------------------------------------------------------
# Run complet lancé par l'API et suivi jusqu'à la fin (copie temporaire)
# ------------------------------------------------------------------

def test_run_complet_lance_par_api_et_suivi_jusqua_la_fin(client_connecte, application):
    reponse = client_connecte.post("/api/runs", json={"mode": "complete", "parametres": {}})
    assert reponse.status_code == 202
    run_id = reponse.get_json()["run_id"]
    assert reponse.get_json()["statut"] == "en_cours"

    # Le verrou refuse proprement un second run pendant l'exécution.
    reponse = client_connecte.post("/api/runs", json={"mode": "complete", "parametres": {}})
    assert reponse.status_code == 409

    statut_final = None
    detail_final = None
    for _ in range(180):
        detail = client_connecte.get(f"/api/runs/{run_id}")
        assert detail.status_code == 200
        detail_final = detail.get_json()
        statut_final = detail_final["run"]["statut"]
        if statut_final in {"succes", "echec", "succes_hors_sla"}:
            break
        time.sleep(1)
    assert statut_final in {"succes", "succes_hors_sla"}

    # Structure détaillée du run suivi.
    run = detail_final["run"]
    assert run["type_execution"] == "complete"
    assert run["utilisateur"] == "testeur_interface"
    assert detail_final["actif"] is False
    noms_etapes = [e["nom_etape"] for e in detail_final["etapes"]]
    assert noms_etapes == ["landing", "bronze", "validation", "silver", "gold", "alertes"]
    for etape in detail_final["etapes"]:
        for cle in ("statut", "date_debut", "duree_s", "tentative", "max_tentatives", "lignes_traitees", "message_erreur"):
            assert cle in etape
        assert etape["statut"] == "reussie"
    assert detail_final["quarantaine"] is not None
    assert detail_final["quarantaine"]["nb"] > 0

    # Les logs de l'étape validation sont lisibles et mentionnent la quarantaine.
    logs = client_connecte.get(f"/api/runs/{run_id}/etapes/validation/logs")
    assert logs.status_code == 200
    donnees_logs = logs.get_json()
    assert donnees_logs["etape"] == "validation"
    assert isinstance(donnees_logs["logs"], list) and donnees_logs["logs"]
    messages = [entree.get("message", "") for entree in donnees_logs["logs"]]
    assert any("quarantaine" in message for message in messages)

    reponse = client_connecte.get(f"/api/runs/{run_id}/etapes/etape_inventee/logs")
    assert reponse.status_code == 404

    # Une notification de quarantaine a été créée pour ce run.
    notifications = client_connecte.get("/api/notifications").get_json()["notifications"]
    assert any(
        n["run_id"] == run_id and n["niveau"] == "info"
        for n in notifications
    )
