"""Routes Flask : pages HTML et API JSON internes.

Toutes les pages et routes JSON métier exigent une session authentifiée, à
l'exception de la page de connexion et des fichiers statiques. Conformément au
cahier des charges, il n'y a ni CSRF, ni limitation des tentatives, ni contrôle
de rôle : tout utilisateur connecté peut tout faire.
"""

import json
import time
from pathlib import Path
from urllib.parse import urlparse

from flask import (
    current_app,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)

from app.auth import (
    MESSAGE_CONNEXION_GENERIQUE,
    connecter_utilisateur,
    deconnecter_utilisateur,
    journaliser_action,
    utilisateur_depuis_session,
    verifier_identifiants,
)
from app.dashboard import donnees_dashboard
from app.database import fermer_connexion, ouvrir_connexion
from app.donnees import (
    CLE_QUARANTAINE,
    JEUX_SQL,
    consulter_jeu_sql,
    consulter_quarantaine,
    jeux_disponibles,
)
from app.executeur import RunDejaActif, lire_run_et_etapes, run_actif
from app.notifications import (
    compter_notifications_non_lues,
    lister_notifications,
    marquer_notification_lue,
)
from pipelines.principal import (
    CheminsPipeline,
    categories_en_quarantaine,
    executer_pipeline,
)

LIMITE_RUNS_DEFAUT = 100
LIMITE_RUNS_MAX = 200


def _chemin_api() -> bool:
    """Indique si la requête courante appartient à l'API JSON."""
    return request.path.startswith("/api/")


def _reponse_authentification_requise():
    """Réponse cohérente pour une page ou une API sans session valide."""
    if _chemin_api():
        return jsonify({"erreur": "authentification requise"}), 401
    return redirect(url_for("connexion", next=request.path))


def _redirection_locale(cible: str | None) -> str:
    """N'accepte qu'une redirection relative locale afin d'éviter les redirections externes."""
    if not cible:
        return url_for("lancer")
    analyse = urlparse(cible)
    if analyse.scheme or analyse.netloc or not cible.startswith("/"):
        return url_for("lancer")
    return cible


def _extraire_quarantaine(details: dict) -> dict | None:
    """Recherche les fichiers rejetés d'un run dans les résultats persistés."""
    resultats = details.get("resultats")
    if not isinstance(resultats, dict):
        return None
    for resultat in resultats.values():
        if not isinstance(resultat, dict):
            continue
        fichiers = resultat.get("fichiers_invalides")
        if fichiers:
            return {
                "nb": len(fichiers),
                "fichiers": [
                    {
                        "nom_fichier": f.get("nom_fichier"),
                        "categorie": f.get("categorie"),
                    }
                    for f in fichiers
                ],
            }
    return None


def enregistrer_routes(application) -> None:
    """Enregistre les contrôles de session, les pages et les routes JSON."""

    def chemin_bd():
        return current_app.config["CHEMIN_BD"]

    def chemins_pipeline() -> CheminsPipeline:
        return CheminsPipeline(racine=Path(current_app.config["RACINE_PROJET"]))

    def journaliser(nom_utilisateur, action, parametres, resultat):
        journaliser_action(
            chemin_bd(),
            nom_utilisateur=nom_utilisateur,
            action=action,
            parametres=parametres,
            resultat=resultat,
        )

    @application.before_request
    def proteger_requetes():
        """Exige une session authentifiée et applique l'expiration glissante."""
        if request.endpoint == "static":
            return None

        utilisateur = utilisateur_depuis_session()
        if utilisateur is not None:
            try:
                derniere_activite = float(session.get("derniere_activite") or 0.0)
            except (TypeError, ValueError):
                derniere_activite = 0.0
            expiration = float(current_app.config["SESSION_EXPIRATION_SECONDES"])
            if time.time() - derniere_activite > expiration:
                deconnecter_utilisateur()
                utilisateur = None

        if request.endpoint == "connexion":
            return None
        if utilisateur is None:
            return _reponse_authentification_requise()

        session["derniere_activite"] = time.time()
        return None

    @application.after_request
    def interdire_cache_api(reponse):
        """Empêche le navigateur de réutiliser une ancienne réponse JSON en suivi direct."""
        if _chemin_api():
            reponse.headers["Cache-Control"] = "no-store"
        return reponse

    @application.context_processor
    def injecter_contexte_commun():
        contexte = {"utilisateur_actuel": utilisateur_depuis_session(), "non_lues_menu": 0}
        if contexte["utilisateur_actuel"] is not None:
            try:
                contexte["non_lues_menu"] = compter_notifications_non_lues(chemin_bd())
            except Exception:
                current_app.logger.exception("Impossible de compter les notifications non lues")
        return contexte

    # ------------------------------------------------------------------
    # Connexion simple
    # ------------------------------------------------------------------

    @application.route("/connexion", methods=["GET", "POST"])
    def connexion():
        if request.method in {"GET", "HEAD"}:
            if utilisateur_depuis_session() is not None:
                return redirect(url_for("lancer"))
            return render_template("connexion.html", erreur=None)

        nom = (request.form.get("nom_utilisateur") or "").strip()
        mot_de_passe = request.form.get("mot_de_passe") or ""
        adresse_ip = request.remote_addr or "inconnue"
        parametres_audit = {"nom_saisi": nom, "adresse_ip": adresse_ip}

        utilisateur = verifier_identifiants(chemin_bd(), nom, mot_de_passe)
        if utilisateur is None:
            journaliser(nom, "connexion", parametres_audit, "echec")
            return render_template("connexion.html", erreur=MESSAGE_CONNEXION_GENERIQUE), 401

        connecter_utilisateur(utilisateur)
        journaliser(utilisateur["nom"], "connexion", parametres_audit, "succes")
        return redirect(_redirection_locale(request.form.get("next") or request.args.get("next")))

    @application.route("/deconnexion", methods=["POST"])
    def deconnexion():
        utilisateur = utilisateur_depuis_session()
        if utilisateur is not None:
            journaliser(utilisateur["nom"], "deconnexion", {}, "succes")
        deconnecter_utilisateur()
        return redirect(url_for("connexion"))

    # ------------------------------------------------------------------
    # Pages HTML
    # ------------------------------------------------------------------

    @application.route("/")
    def accueil():
        return redirect(url_for("lancer"))

    @application.get("/lancer")
    def lancer():
        categories = sorted(categories_en_quarantaine(chemins_pipeline().quarantaine))
        return render_template("lancer.html", categories_quarantaine=categories, page_active="lancer")

    @application.get("/executions")
    def executions():
        return render_template("executions.html", page_active="executions")

    @application.get("/donnees")
    def donnees():
        return render_template("donnees.html", page_active="donnees")

    @application.get("/notifications")
    def notifications():
        return render_template("notifications.html", page_active="notifications")

    @application.get("/dashboard")
    def dashboard():
        return render_template("dashboard.html", page_active="dashboard")

    # ------------------------------------------------------------------
    # API JSON — runs
    # ------------------------------------------------------------------

    @application.get("/api/runs")
    def api_runs():
        try:
            limite = int(request.args.get("limite", str(LIMITE_RUNS_DEFAUT)))
        except (TypeError, ValueError):
            return jsonify({"erreur": "limite invalide"}), 400
        limite = min(LIMITE_RUNS_MAX, max(1, limite))

        connexion = ouvrir_connexion(chemin_bd())
        try:
            lignes = connexion.execute(
                """
                SELECT run_id, type_execution, utilisateur, statut,
                       date_debut, date_fin, duree_s, nb_lignes, sla_respecte
                FROM pipeline_runs
                ORDER BY date_debut DESC
                LIMIT ?
                """,
                (limite,),
            ).fetchall()
        finally:
            fermer_connexion(connexion)

        return jsonify({
            "runs": [dict(ligne) for ligne in lignes],
            "run_actif": run_actif(),
        })

    @application.get("/api/runs/<run_id>")
    def api_run_detail(run_id):
        lecture = lire_run_et_etapes(chemin_bd(), run_id)
        if lecture is None:
            return jsonify({"erreur": "run introuvable"}), 404

        run = dict(lecture["run"])
        try:
            details = json.loads(run.pop("details", None) or "{}")
        except (TypeError, ValueError):
            details = {}
        run["parametres"] = details.get("parametres")
        # Les étapes et leurs journaux restent disponibles via l'API dédiée.
        run.pop("dag_id", None)

        etapes = []
        for etape in lecture["etapes"]:
            etape = dict(etape)
            etape.pop("logs", None)
            etapes.append(etape)

        return jsonify({
            "run": run,
            "etapes": etapes,
            "quarantaine": _extraire_quarantaine(details),
            "actif": run_actif() == run_id,
        })

    @application.get("/api/runs/<run_id>/etapes/<nom_etape>/logs")
    def api_run_logs(run_id, nom_etape):
        lecture = lire_run_et_etapes(chemin_bd(), run_id)
        if lecture is None:
            return jsonify({"erreur": "run introuvable"}), 404

        etape = next((dict(e) for e in lecture["etapes"] if e["nom_etape"] == nom_etape), None)
        if etape is None:
            return jsonify({"erreur": "étape introuvable"}), 404

        try:
            logs = json.loads(etape.pop("logs", None) or "[]")
        except (TypeError, ValueError):
            logs = []
        if not isinstance(logs, list):
            logs = []
        return jsonify({"run_id": run_id, "etape": etape["nom_etape"], "logs": logs})

    @application.post("/api/runs")
    def api_lancer_run():
        utilisateur = utilisateur_depuis_session()
        nom_utilisateur = utilisateur["nom"] if utilisateur else "inconnu"
        donnees = request.get_json(silent=True) if request.is_json else None
        mode = donnees.get("mode") if isinstance(donnees, dict) else None
        parametres = donnees.get("parametres", {}) if isinstance(donnees, dict) else None
        parametres_audit = {"mode": mode, "parametres": parametres}

        if not request.is_json:
            journaliser(nom_utilisateur, "lancement_run", {"type_contenu": request.content_type}, "refuse_format")
            return jsonify({"erreur": "corps JSON requis"}), 415

        if not mode or not isinstance(parametres, dict):
            journaliser(nom_utilisateur, "lancement_run", parametres_audit, "refuse_validation")
            return jsonify({"erreur": "mode et parametres JSON sont requis"}), 400

        try:
            resultat = executer_pipeline(
                mode,
                parametres,
                chemins=chemins_pipeline(),
                utilisateur=nom_utilisateur,
                en_arriere_plan=True,
            )
        except ValueError as exc:
            journaliser(nom_utilisateur, "lancement_run", parametres_audit, "refuse_validation")
            return jsonify({"erreur": str(exc)}), 400
        except RunDejaActif:
            journaliser(nom_utilisateur, "lancement_run", parametres_audit, "refuse_verrou")
            return jsonify({"erreur": "un run est déjà actif"}), 409
        except Exception:
            journaliser(nom_utilisateur, "lancement_run", parametres_audit, "erreur")
            current_app.logger.exception("Échec inattendu du lancement de run")
            return jsonify({"erreur": "erreur interne lors du lancement"}), 500

        parametres_acceptes = {
            "mode": mode,
            "parametres": parametres,
            "run_id": resultat["run_id"],
        }
        journaliser(nom_utilisateur, "lancement_run", parametres_acceptes, "accepte")
        return jsonify({"run_id": resultat["run_id"], "statut": resultat["statut"]}), 202

    # ------------------------------------------------------------------
    # API JSON — notifications
    # ------------------------------------------------------------------

    @application.get("/api/notifications")
    def api_notifications():
        try:
            limite = int(request.args.get("limite", "50"))
            notifications = lister_notifications(
                chemin_bd(),
                limite=limite,
                inclure_lues=request.args.get("inclure_lues", "1") not in {"0", "false", "non"},
            )
        except ValueError:
            return jsonify({"erreur": "paramètres de lecture invalides"}), 400
        return jsonify(
            {
                "notifications": notifications,
                "non_lues": compter_notifications_non_lues(chemin_bd()),
            }
        )

    @application.post("/api/notifications/<int:id_notification>/lu")
    def api_notification_lue(id_notification):
        try:
            modifiee = marquer_notification_lue(id_notification, chemin_bd=chemin_bd())
        except ValueError:
            return jsonify({"erreur": "identifiant de notification invalide"}), 400
        return jsonify({
            "ok": True,
            "modifiee": modifiee,
            "non_lues": compter_notifications_non_lues(chemin_bd()),
        })

    # ------------------------------------------------------------------
    # API JSON — consultation des données en lecture seule
    # ------------------------------------------------------------------

    @application.get("/api/donnees")
    def api_donnees():
        return jsonify({"jeux": jeux_disponibles()})

    @application.get("/api/donnees/<jeu>")
    def api_donnees_jeu(jeu):
        try:
            if jeu == CLE_QUARANTAINE:
                resultat = consulter_quarantaine(chemins_pipeline().quarantaine, request.args)
            elif jeu in JEUX_SQL:
                resultat = consulter_jeu_sql(jeu, chemin_bd(), request.args)
            else:
                return jsonify({"erreur": "jeu de données inconnu"}), 404
        except ValueError as exc:
            return jsonify({"erreur": str(exc)}), 400
        return jsonify(resultat)

    # ------------------------------------------------------------------
    # API JSON — dashboard
    # ------------------------------------------------------------------

    @application.get("/api/dashboard")
    def api_dashboard():
        return jsonify(donnees_dashboard(chemin_bd()))
