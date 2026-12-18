"""Tests de la connexion simple et de la création d'utilisateurs.

Conformément au cahier des charges, aucun test de sécurité avancée (CSRF,
limitation des tentatives, en-têtes, rôles) ne subsiste ici.
"""

import json
import sqlite3
import time

import pytest
from werkzeug.security import check_password_hash

import app as module_applicatif
import app.routes as module_routes
from app import create_app
from app.config import SESSION_EXPIRATION_MINUTES, charger_fichier_env
from app.database import initialiser_base_application
from creer_utilisateur import creer_utilisateur, main as main_creer_utilisateur

MOT_DE_PASSE = "MotDePasseTresLong123"


@pytest.fixture
def application(tmp_path):
    """Application Flask de test adossée à une base SQLite temporaire."""
    chemin_bd = tmp_path / "projet.db"
    initialiser_base_application(chemin_bd)
    creer_utilisateur("admin_test", MOT_DE_PASSE, "admin", chemin_bd=chemin_bd)
    creer_utilisateur("lecteur_test", MOT_DE_PASSE, "lecteur", chemin_bd=chemin_bd)
    return create_app(
        {
            "TESTING": True,
            "SECRET_KEY": "x" * 64,
            "CHEMIN_BD": chemin_bd,
        }
    )


@pytest.fixture
def client(application):
    return application.test_client()


def _sql(chemin_bd, sql, parametres=()):
    connexion = sqlite3.connect(chemin_bd)
    connexion.row_factory = sqlite3.Row
    try:
        return [dict(ligne) for ligne in connexion.execute(sql, parametres).fetchall()]
    finally:
        connexion.close()


def _connecter(client, nom="admin_test", mot_de_passe=MOT_DE_PASSE):
    return client.post(
        "/connexion",
        data={"nom_utilisateur": nom, "mot_de_passe": mot_de_passe},
    )


def test_acces_refuse_sans_session_sur_pages_et_api(client):
    page = client.get("/")
    assert page.status_code == 302
    assert "/connexion" in page.headers["Location"]

    api = client.get("/api/notifications")
    assert api.status_code == 401
    assert api.get_json()["erreur"] == "authentification requise"


def test_hachage_connexion_journal_et_deconnexion(application, client):
    chemin_bd = application.config["CHEMIN_BD"]
    utilisateur = _sql(
        chemin_bd,
        "SELECT hash_mot_de_passe FROM utilisateurs WHERE nom = ?",
        ("admin_test",),
    )[0]
    empreinte = utilisateur["hash_mot_de_passe"]
    assert empreinte != MOT_DE_PASSE
    assert "$" in empreinte
    assert check_password_hash(empreinte, MOT_DE_PASSE) is True
    assert check_password_hash(empreinte, "mauvais mot de passe") is False

    reponse = _connecter(client)
    assert reponse.status_code == 302
    assert reponse.headers["Location"] == "/lancer"
    cookie = reponse.headers.get("Set-Cookie", "")
    assert "HttpOnly" in cookie
    assert "Expires=" in cookie

    accueil = client.get("/lancer")
    assert accueil.status_code == 200
    assert b"admin_test" in accueil.data
    journal_connexion = _sql(
        chemin_bd,
        "SELECT resultat FROM journal_actions WHERE action = ? AND nom_utilisateur = ?",
        ("connexion", "admin_test"),
    )
    assert any(ligne["resultat"] == "succes" for ligne in journal_connexion)

    sortie = client.post("/deconnexion", data={})
    assert sortie.status_code == 302
    assert client.get("/").status_code == 302
    journal_sortie = _sql(
        chemin_bd,
        "SELECT resultat FROM journal_actions WHERE action = ? AND nom_utilisateur = ?",
        ("deconnexion", "admin_test"),
    )
    assert journal_sortie[-1]["resultat"] == "succes"


def test_identifiants_invalides_sont_refuses(application, client):
    reponse = _connecter(client, mot_de_passe="mauvais mot de passe")
    assert reponse.status_code == 401
    corps = reponse.data.decode("utf-8")
    assert "invalide" in corps
    assert client.get("/").status_code == 302

    journal = _sql(
        application.config["CHEMIN_BD"],
        "SELECT resultat FROM journal_actions WHERE action = ?",
        ("connexion",),
    )
    assert any(ligne["resultat"] == "echec" for ligne in journal)


def test_tout_utilisateur_connecte_peut_lancer_un_run(application, client, monkeypatch):
    appels = {}

    def faux_pipeline(mode, parametres, **kwargs):
        appels["mode"] = mode
        appels["parametres"] = parametres
        appels["kwargs"] = kwargs
        return {"run_id": "run-test", "statut": "en_cours"}

    monkeypatch.setattr(module_routes, "executer_pipeline", faux_pipeline)

    # Un compte lecteur a exactement les mêmes droits qu'un admin : un seul niveau d'accès.
    assert _connecter(client, nom="lecteur_test").status_code == 302
    parametres = {"date_debut": "2026-01-01", "date_fin": "2026-01-02"}
    reponse = client.post(
        "/api/runs",
        json={"mode": "backfill_dates", "parametres": parametres},
    )

    assert reponse.status_code == 202
    assert reponse.get_json() == {"run_id": "run-test", "statut": "en_cours"}
    assert appels["mode"] == "backfill_dates"
    assert appels["parametres"] == parametres
    assert appels["kwargs"]["utilisateur"] == "lecteur_test"
    assert appels["kwargs"]["en_arriere_plan"] is True
    assert reponse.headers["Cache-Control"] == "no-store"

    journal = _sql(
        application.config["CHEMIN_BD"],
        "SELECT parametres, resultat FROM journal_actions WHERE action = ? AND nom_utilisateur = ?",
        ("lancement_run", "lecteur_test"),
    )
    assert journal[-1]["resultat"] == "accepte"
    audit = json.loads(journal[-1]["parametres"])
    assert audit["mode"] == "backfill_dates"
    assert audit["run_id"] == "run-test"


def test_session_expire_apres_inactivite_et_est_glissante(client):
    assert SESSION_EXPIRATION_MINUTES == 30
    assert _connecter(client).status_code == 302

    ancienne_activite = time.time() - (29 * 60)
    with client.session_transaction() as session:
        session["derniere_activite"] = ancienne_activite
    assert client.get("/lancer").status_code == 200
    with client.session_transaction() as session:
        assert float(session["derniere_activite"]) > ancienne_activite

    with client.session_transaction() as session:
        session["derniere_activite"] = time.time() - (31 * 60)
    reponse = client.get("/")
    assert reponse.status_code == 302
    assert "/connexion" in reponse.headers["Location"]
    assert client.get("/api/notifications").status_code == 401


def test_absence_de_code_en_ligne_dans_la_page_de_connexion(client):
    reponse = client.get("/connexion")
    assert reponse.status_code == 200
    corps = reponse.data.lower()
    assert b"<style" not in corps
    assert b"style=" not in corps
    # Les seuls scripts autorisés sont des fichiers externes, jamais de code en ligne.
    for morceau in corps.split(b"<script")[1:]:
        assert morceau.lstrip().startswith(b" src=") or morceau.lstrip().startswith(b"src=")

    entete = client.head("/connexion")
    assert entete.status_code == 200


def test_aucun_utilisateur_par_defaut_nest_cree(tmp_path):
    chemin_bd = tmp_path / "base_vierge.db"
    initialiser_base_application(chemin_bd)
    lignes = _sql(chemin_bd, "SELECT COUNT(*) AS nombre FROM utilisateurs")
    assert lignes[0]["nombre"] == 0


def test_creation_utilisateur_interactive_hache_et_refuse_les_doublons(tmp_path, capsys):
    chemin_bd = tmp_path / "utilisateurs.db"
    mots_de_passe = iter([MOT_DE_PASSE, MOT_DE_PASSE])
    code = main_creer_utilisateur(
        ["--role", "lecteur"],
        chemin_bd=chemin_bd,
        input_func=lambda _invite: "nouvel_utilisateur",
        getpass_func=lambda _invite: next(mots_de_passe),
    )
    assert code == 0
    assert "nouvel_utilisateur" in capsys.readouterr().out

    lignes = _sql(
        chemin_bd,
        "SELECT nom, hash_mot_de_passe, role FROM utilisateurs WHERE nom = ?",
        ("nouvel_utilisateur",),
    )
    assert len(lignes) == 1
    assert lignes[0]["role"] == "lecteur"
    assert lignes[0]["hash_mot_de_passe"] != MOT_DE_PASSE
    assert check_password_hash(lignes[0]["hash_mot_de_passe"], MOT_DE_PASSE)

    with pytest.raises(ValueError):
        creer_utilisateur("nouvel_utilisateur", MOT_DE_PASSE, "lecteur", chemin_bd=chemin_bd)
    with pytest.raises(ValueError):
        creer_utilisateur("autre_utilisateur", "trop-court", "lecteur", chemin_bd=chemin_bd)
    with pytest.raises(ValueError):
        creer_utilisateur("autre_utilisateur", MOT_DE_PASSE, "superadmin", chemin_bd=chemin_bd)


def test_lecture_fichier_env_et_secret_depuis_environnement(tmp_path, monkeypatch):
    chemin_env = tmp_path / ".env"
    chemin_env.write_text(
        "# commentaire\nSECRET_KEY=\"cle-de-test-0123456789abcdef0123456789abcdef\"\nFLASK_PORT=5099\n",
        encoding="utf-8",
    )
    valeurs = charger_fichier_env(chemin_env)
    assert valeurs["SECRET_KEY"] == "cle-de-test-0123456789abcdef0123456789abcdef"
    assert valeurs["FLASK_PORT"] == "5099"

    monkeypatch.setattr(
        module_applicatif,
        "parametre",
        lambda nom, defaut=None: "z" * 64 if nom == "SECRET_KEY" else defaut,
    )
    application = create_app({"TESTING": True})
    assert application.config["SECRET_KEY"] == "z" * 64


def test_configuration_secrete_est_obligatoire():
    with pytest.raises(RuntimeError):
        create_app({"SECRET_KEY": "trop-courte"})
