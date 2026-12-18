"""Pipeline principal local : ingestion batch, validation, Silver, Gold et retraitements.

Ce module est l'unique point d'entrée métier des cinq modes d'exécution. Il
oriente les fonctions existantes de ``scripts/`` dans l'exécuteur maison, sans
créer un second mécanisme d'ingestion ni réintroduire l'ancienne ingestion API.
"""

import re
from dataclasses import dataclass
from pathlib import Path

from app.config import (
    DELAI_INITIAL_RETRY_S,
    MAX_TENTATIVES_DEFAUT,
    TIMEOUT_ETAPE_DEFAUT_S,
)
from app.database import fermer_connexion, ouvrir_connexion
from app.executeur import (
    ContexteEtape,
    DefinitionEtape,
    demarrer_run_arriere_plan,
    executer_run,
    lire_run_et_etapes,
)
from app.notifications import (
    notifier_alertes_actives,
    notifier_erreur_etape,
    notifier_quarantaine_run,
)
from scripts.backfill_lib import (
    lister_quarantaine,
    recalculer_jours_manquants,
    recalculer_plage,
    retraiter_quarantaine,
    selectionner,
    valider_date,
)
from scripts.chargement_incremental import (
    FLUX_SILVER_LECTURES,
    charger_lot_incremental_sqlite,
    exporter_silver_et_bilan_incremental,
    identifier_fichiers_a_charger,
    lire_ou_initialiser_etat_pipeline,
)
from scripts.dataops_lib import ecrire_json_atomique, maintenant_utc
from scripts.detection_anomalies import (
    charger_regles_metier,
    enrichir_et_verifier_vue_sql,
)
from scripts.ingestion_batch import (
    archiver_depuis_landing,
    deposer_landing,
    detecter_fichiers_landing,
    lister_sources,
)
from scripts.ingestion_sql import (
    charger_silver_machines_depuis_bronze,
    extraire_et_archiver_referentiel_sql,
)
from scripts.production_gold import (
    exporter_tables_gold,
    produire_alertes_gold,
    produire_indicateurs_gold,
    produire_qualite_gold,
)
from scripts.quarantaine import mettre_en_quarantaine
from scripts.validation_donnees import (
    charger_contrat_donnees,
    controler_doublons_inter_fichiers,
    valider_fichier,
)

RACINE_PROJET = Path(__file__).resolve().parent.parent

MODE_COMPLET = "complete"
MODE_BACKFILL_DATES = "backfill_dates"
MODE_BACKFILL_MANQUANTS = "backfill_manquants"
MODE_REPROCESS_CATEGORIE = "reprocess_categorie"
MODE_REPROCESS_FICHIER = "reprocess_fichier"
MODES_PIPELINE = (
    MODE_COMPLET,
    MODE_BACKFILL_DATES,
    MODE_BACKFILL_MANQUANTS,
    MODE_REPROCESS_CATEGORIE,
    MODE_REPROCESS_FICHIER,
)

_PARAMETRES_AUTORISES = {
    MODE_COMPLET: set(),
    MODE_BACKFILL_DATES: {"date_debut", "date_fin"},
    MODE_BACKFILL_MANQUANTS: set(),
    MODE_REPROCESS_CATEGORIE: {"categorie"},
    MODE_REPROCESS_FICHIER: {"nom_fichier", "sha256"},
}
_MOTIF_SHA256_PREFIXE = re.compile(r"[0-9a-f]{8,64}\Z")
_MOTIF_CATEGORIE = re.compile(r"[A-Za-z0-9_-]+\Z")


@dataclass(frozen=True)
class CheminsPipeline:
    """Chemins racine et artefacts utilisés par un run.

    Les tests passent une racine temporaire complète ; l'application utilise la
    racine réelle du projet. Aucun chemin n'est reconstruit depuis des paramètres
    utilisateur, ce qui évite les sorties de répertoire.
    """

    racine: Path = RACINE_PROJET

    @property
    def data(self) -> Path:
        return self.racine / "data"

    @property
    def db(self) -> Path:
        return self.data / "db" / "projet.db"

    @property
    def contrat(self) -> Path:
        return self.racine / "config" / "contrat_donnees.json"

    @property
    def regles(self) -> Path:
        return self.racine / "config" / "regles_metier.json"

    @property
    def source(self) -> Path:
        return self.data / "source"

    @property
    def landing_batch(self) -> Path:
        return self.data / "landing" / "batch"

    @property
    def bronze_batch(self) -> Path:
        return self.data / "bronze" / "batch"

    @property
    def landing_sql(self) -> Path:
        return self.data / "landing" / "sql"

    @property
    def bronze_sql(self) -> Path:
        return self.data / "bronze" / "sql"

    @property
    def quarantaine(self) -> Path:
        return self.data / "quarantine"

    @property
    def staging(self) -> Path:
        return self.data / "staging"

    @property
    def manifeste(self) -> Path:
        return self.staging / "manifeste_valides.json"

    @property
    def silver(self) -> Path:
        return self.data / "silver"

    @property
    def gold(self) -> Path:
        return self.data / "gold"

    @property
    def output(self) -> Path:
        return self.data / "output"

    @property
    def bilan_qualite(self) -> Path:
        return self.output / "bilan_qualite.json"

    @property
    def bilan_silver(self) -> Path:
        return self.output / "bilan_silver.json"

    @property
    def bilan_anomalies(self) -> Path:
        return self.output / "bilan_anomalies.json"

    @property
    def bilan_incremental(self) -> Path:
        return self.output / "bilan_incremental.json"

    @property
    def bilan_gold(self) -> Path:
        return self.output / "bilan_gold.json"

    @property
    def bilan_backfill(self) -> Path:
        return self.output / "bilan_backfill.json"

    @property
    def bilan_reprocessing(self) -> Path:
        return self.output / "bilan_reprocessing.json"


def _relatif_ou_absolu(chemin: Path, racine: Path) -> str:
    """Retourne un chemin POSIX relatif à la racine lorsque c'est possible."""
    try:
        return Path(chemin).resolve().relative_to(Path(racine).resolve()).as_posix()
    except ValueError:
        return Path(chemin).resolve().as_posix()


def _definition(nom: str, ordre: int, fonction) -> DefinitionEtape:
    """Applique les paramètres techniques centralisés à une étape."""
    return DefinitionEtape(
        nom=nom,
        ordre=ordre,
        fonction=fonction,
        max_tentatives=MAX_TENTATIVES_DEFAUT,
        delai_initial_s=DELAI_INITIAL_RETRY_S,
        timeout_s=TIMEOUT_ETAPE_DEFAUT_S,
    )


def categories_en_quarantaine(dossier_quarantaine: Path | str) -> list[str]:
    """Liste les catégories réellement présentes dans les rapports de quarantaine."""
    return sorted({
        f["categorie"]
        for f in lister_quarantaine(Path(dossier_quarantaine))
        if f.get("categorie")
    })


def _nettoyer_parametres(parametres: dict | None) -> dict:
    """Supprime les valeurs vides et normalise les chaînes sans accepter de type inconnu."""
    if parametres is None:
        return {}
    if not isinstance(parametres, dict):
        raise ValueError("Les paramètres du pipeline doivent être un dictionnaire")
    nettoyes = {}
    for cle, valeur in parametres.items():
        if not isinstance(cle, str):
            raise ValueError("Les noms de paramètres doivent être des chaînes")
        if valeur is None:
            continue
        if isinstance(valeur, str):
            valeur = valeur.strip()
            if valeur == "":
                continue
        nettoyes[cle] = valeur
    return nettoyes


def _valider_nom_fichier_quarantaine(nom_fichier: str) -> str:
    """Impose un nom ou joker simple, sans séparateur ni traversal.

    Le joker est volontairement limité au nom de fichier (par exemple ``*.csv``),
    conformément au reprocessing historique. Il ne peut jamais désigner un chemin.
    """
    if not isinstance(nom_fichier, str) or not nom_fichier.strip():
        raise ValueError("nom_fichier doit être une chaîne non vide")
    nom = nom_fichier.strip()
    if (
        nom in {".", ".."}
        or "/" in nom
        or "\\" in nom
        or ":" in nom
        or Path(nom).name != nom
    ):
        raise ValueError("nom_fichier doit rester un nom ou joker de fichier, sans chemin")
    return nom


def valider_parametres_mode(
    mode: str,
    parametres: dict | None = None,
    *,
    dossier_quarantaine: Path | str | None = None,
) -> dict:
    """Valide côté serveur un mode et retourne ses paramètres normalisés.

    Cette fonction est volontairement indépendante de Flask afin d'être réutilisée
    par la page de lancement et par les tests. Elle lève ``ValueError`` avec un
    message français en cas de paramètre invalide.
    """
    if mode not in MODES_PIPELINE:
        raise ValueError(f"Mode de pipeline inconnu : {mode!r}")

    params = _nettoyer_parametres(parametres)
    inconnus = sorted(set(params) - _PARAMETRES_AUTORISES[mode])
    if inconnus:
        raise ValueError(f"Paramètre(s) non autorisé(s) pour {mode} : {', '.join(inconnus)}")

    if mode == MODE_BACKFILL_DATES:
        if "date_debut" not in params or "date_fin" not in params:
            raise ValueError("backfill_dates exige date_debut et date_fin")
        debut = valider_date(str(params["date_debut"]), "date_debut")
        fin = valider_date(str(params["date_fin"]), "date_fin")
        if debut > fin:
            raise ValueError("date_debut doit être antérieure ou égale à date_fin")
        params["date_debut"] = debut
        params["date_fin"] = fin
        return params

    if mode == MODE_REPROCESS_CATEGORIE:
        categorie = params.get("categorie")
        if not isinstance(categorie, str) or not _MOTIF_CATEGORIE.fullmatch(categorie):
            raise ValueError("categorie invalide")
        dossier_q = Path(dossier_quarantaine) if dossier_quarantaine is not None else CheminsPipeline().quarantaine
        if categorie not in categories_en_quarantaine(dossier_q):
            raise ValueError("catégorie absente de la quarantaine")
        params["categorie"] = categorie
        return params

    if mode == MODE_REPROCESS_FICHIER:
        nom = params.get("nom_fichier")
        sha = params.get("sha256")
        if nom is None and sha is None:
            raise ValueError("reprocess_fichier exige nom_fichier ou sha256")
        if nom is not None:
            if not isinstance(nom, str):
                raise ValueError("nom_fichier doit être une chaîne")
            params["nom_fichier"] = _valider_nom_fichier_quarantaine(nom)
        if sha is not None:
            if not isinstance(sha, str) or not _MOTIF_SHA256_PREFIXE.fullmatch(sha.lower()):
                raise ValueError("sha256 doit être un préfixe hexadécimal de 8 à 64 caractères")
            params["sha256"] = sha.lower()

        dossier_q = Path(dossier_quarantaine) if dossier_quarantaine is not None else CheminsPipeline().quarantaine
        selection = selectionner(
            lister_quarantaine(dossier_q),
            nom_fichier=params.get("nom_fichier"),
            sha256=params.get("sha256"),
        )
        if not selection or not any(f.get("present") for f in selection):
            raise ValueError("fichier absent de la quarantaine")
        return params

    return params


def _construire_etapes_complete(chemins: CheminsPipeline) -> list[DefinitionEtape]:
    """Construit les six étapes du run complet Landing → Alertes."""

    def etape_landing(contexte: ContexteEtape) -> dict:
        sources = lister_sources(dossier_source=chemins.source)
        if not sources:
            raise RuntimeError("Aucun fichier batch source à ingérer")

        resultats = []
        for source in sources:
            contexte.verifier_timeout()
            info = deposer_landing(source, dossier_landing=chemins.landing_batch)
            resultats.append({
                "nom_fichier": source.name,
                "statut_landing": info["statut_landing"],
                "sha256": info["sha256"],
            })
            contexte.journaler("fichier déposé en Landing", fichier=source.name, statut=info["statut_landing"])

        contexte.ajouter_lignes(len(resultats))
        return {
            "nb_fichiers": len(resultats),
            "nb_deposes": sum(1 for r in resultats if r["statut_landing"] == "depose"),
            "nb_deja_present": sum(1 for r in resultats if r["statut_landing"] == "deja_present"),
            "fichiers": resultats,
        }

    def etape_bronze(contexte: ContexteEtape) -> dict:
        etat = detecter_fichiers_landing(
            dossier_landing=chemins.landing_batch,
            dossier_source=chemins.source,
            dossier_bronze=chemins.bronze_batch,
            dossier_racine=chemins.racine,
        )
        if not etat["pret"]:
            raise RuntimeError("La zone Landing est incomplète pour les sources découvertes")

        archives = []
        for entree in etat["fichiers"]:
            contexte.verifier_timeout()
            archive = archiver_depuis_landing(
                chemins.racine / entree["chemin_source"],
                chemins.racine / entree["chemin_landing"],
                dossier_landing=chemins.landing_batch,
                dossier_bronze=chemins.bronze_batch,
                dossier_racine=chemins.racine,
                lever_si_erreur=True,
            )
            archives.append(archive)
            contexte.journaler("fichier archivé en Bronze", fichier=archive["nom_fichier"], statut=archive["statut"])

        contexte.ajouter_lignes(len(archives))
        return {
            "nb_fichiers": len(archives),
            "nb_nouveaux": sum(1 for a in archives if a["statut"] == "archive"),
            "nb_deja_archives": sum(1 for a in archives if a["statut"] == "deja_archive"),
            "archives": archives,
        }

    def etape_validation(contexte: ContexteEtape) -> dict:
        archives = contexte.resultats_precedents["bronze"]["archives"]
        validations = []
        for archive in archives:
            contexte.verifier_timeout()
            resultat = valider_fichier(
                chemins.racine / archive["chemin_bronze"],
                archive["format"],
                nom_fichier=archive["nom_fichier"],
                sha256_attendu=archive["empreinte_sha256"],
                chemin_contrat=chemins.contrat,
                dossier_racine=chemins.racine,
            )
            validations.append(resultat)
            contexte.journaler(
                "fichier validé",
                fichier=resultat["nom_fichier"],
                valide=resultat["valide"],
                categorie=resultat["categorie_principale"],
            )

        synthese = controler_doublons_inter_fichiers(validations, dossier_racine=chemins.racine)
        resultats_quarantaine = []
        for invalide in synthese["invalides"]:
            contexte.verifier_timeout()
            resultat_q = mettre_en_quarantaine(
                invalide,
                dossier_quarantaine=chemins.quarantaine,
                dossier_racine=chemins.racine,
            )
            resultats_quarantaine.append(resultat_q)
            contexte.journaler(
                "fichier mis en quarantaine",
                fichier=resultat_q["nom_fichier"],
                categorie=resultat_q["categorie"],
                statut=resultat_q["statut"],
            )

        if resultats_quarantaine:
            contexte.verifier_timeout()
            notification_q = notifier_quarantaine_run(
                contexte.run_id,
                resultats_quarantaine,
                chemin_bd=chemins.db,
            )
            contexte.journaler(
                "notification de quarantaine traitée",
                cree=notification_q["cree"],
                cle_dedup=notification_q["cle_dedup"],
            )

        contrat = charger_contrat_donnees(chemins.contrat)
        entrees_manifeste = [{
            "nom_fichier": item["nom_fichier"],
            "chemin_bronze": item["chemin_bronze"],
            "source": item["source"],
            "sha256": item["sha256"],
            "nb_releves": item["nb_releves"],
            "version_contrat": item["version_contrat"],
            "statut_validation": "valide",
        } for item in synthese["valides"]]
        manifeste = {
            "version_contrat": contrat["version"],
            "date_generation": maintenant_utc(),
            "nb_fichiers_valides": len(entrees_manifeste),
            "total_releves": sum(e["nb_releves"] for e in entrees_manifeste),
            "fichiers": entrees_manifeste,
        }
        ecrire_json_atomique(chemins.manifeste, manifeste)

        total_fichiers = len(synthese["valides"]) + len(synthese["invalides"])
        erreurs_par_categorie = {}
        for item in synthese["invalides"]:
            categorie = item["categorie_principale"]
            erreurs_par_categorie[categorie] = erreurs_par_categorie.get(categorie, 0) + 1

        bilan_qualite = {
            "version_contrat": contrat["version"],
            "date_bilan": maintenant_utc(),
            "nb_fichiers_analyses": total_fichiers,
            "nb_fichiers_valides": len(synthese["valides"]),
            "nb_fichiers_invalides": len(synthese["invalides"]),
            "nb_releves_acceptes": synthese["nb_releves_acceptes"],
            "nb_udi_uniques": synthese["nb_udi_uniques"],
            "nb_doublons_detectes": synthese["nb_doublons_inter_fichiers"],
            "taux_conformite_pct": round(100 * len(synthese["valides"]) / total_fichiers, 2) if total_fichiers else 0.0,
            "erreurs_par_categorie": erreurs_par_categorie,
            "fichiers_acceptes": [x["nom_fichier"] for x in synthese["valides"]],
            "fichiers_quarantaine": [x["nom_fichier"] for x in synthese["invalides"]],
            "manifeste_silver": {
                "total_releves": manifeste["total_releves"],
                "chemin_manifeste": _relatif_ou_absolu(chemins.manifeste, chemins.racine),
                "nb_fichiers_valides": len(entrees_manifeste),
            },
            "quarantaine": {
                "nb_fichiers_quarantaine": len(resultats_quarantaine),
                "fichiers": resultats_quarantaine,
            },
        }
        ecrire_json_atomique(chemins.bilan_qualite, bilan_qualite)

        lignes_lues = sum(int(v.get("nb_releves") or 0) for v in validations)
        contexte.ajouter_lignes(lignes_lues)
        return {
            **{k: bilan_qualite[k] for k in (
                "nb_fichiers_analyses",
                "nb_fichiers_valides",
                "nb_fichiers_invalides",
                "nb_releves_acceptes",
                "nb_udi_uniques",
                "nb_doublons_detectes",
                "taux_conformite_pct",
            )},
            "nb_releves_lus": lignes_lues,
            "fichiers_valides": entrees_manifeste,
            "fichiers_invalides": [
                {
                    "nom_fichier": x["nom_fichier"],
                    "categorie": x["categorie_principale"],
                    "nb_releves": x.get("nb_releves", 0),
                }
                for x in synthese["invalides"]
            ],
            "chemin_manifeste": bilan_qualite["manifeste_silver"]["chemin_manifeste"],
            "bilan_qualite": bilan_qualite,
        }

    def _resume_incremental_sans_fichier(contexte: ContexteEtape, version_contrat: str) -> dict:
        etat = lire_ou_initialiser_etat_pipeline(
            chemin_bd=chemins.db,
            chemin_manifeste=None,
            chemin_contrat=chemins.contrat,
            chemin_regles=chemins.regles,
            dossier_racine=chemins.racine,
            run_id=contexte.run_id,
        )
        regles = charger_regles_metier(chemins.regles)
        watermark = {
            "date_mesure": etat["watermark_date_mesure"],
            "udi": int(etat["watermark_udi"]),
        }
        return {
            "flux_id": FLUX_SILVER_LECTURES,
            "run_id": contexte.run_id,
            "date_traitement": maintenant_utc(),
            "statut_traitement": "SUCCES_AUCUN_FICHIER_VALIDE",
            "version_contrat": version_contrat,
            "version_regles_metier": regles["version"],
            "nb_fichiers_examines": 0,
            "nb_fichiers_nouveaux": 0,
            "nb_fichiers_deja_charges": 0,
            "nb_fichiers_modifies": 0,
            "nb_releves_lus": 0,
            "nb_releves_inseres": 0,
            "nb_releves_mis_a_jour": 0,
            "nb_releves_identiques_ignores": 0,
            "nb_conflits": 0,
            "nb_releves_arrives_en_retard": 0,
            "nb_recalculs_coherence": 0,
            "watermark_avant": dict(watermark),
            "watermark_apres": dict(watermark),
            "watermark_a_progresse": False,
        }

    def etape_silver(contexte: ContexteEtape) -> dict:
        validation = contexte.resultats_precedents["validation"]
        if validation["nb_fichiers_valides"] > 0:
            contexte.verifier_timeout()
            lire_ou_initialiser_etat_pipeline(
                chemin_bd=chemins.db,
                chemin_manifeste=chemins.manifeste,
                chemin_contrat=chemins.contrat,
                chemin_regles=chemins.regles,
                dossier_racine=chemins.racine,
                run_id=contexte.run_id,
            )
            contexte.verifier_timeout()
            plan = identifier_fichiers_a_charger(
                chemin_manifeste=chemins.manifeste,
                chemin_contrat=chemins.contrat,
                chemin_bd=chemins.db,
                dossier_racine=chemins.racine,
            )
            contexte.verifier_timeout()
            resume_inc = charger_lot_incremental_sqlite(
                plan,
                chemin_bd=chemins.db,
                chemin_contrat=chemins.contrat,
                chemin_regles=chemins.regles,
                dossier_racine=chemins.racine,
                run_id=contexte.run_id,
                avant_fichier=lambda _entree: contexte.verifier_timeout(),
                avant_lot=lambda _nb_lues: contexte.verifier_timeout(),
            )
        else:
            resume_inc = _resume_incremental_sans_fichier(contexte, validation["bilan_qualite"]["version_contrat"])

        contexte.verifier_timeout()
        info_sql = extraire_et_archiver_referentiel_sql(
            chemin_source_db=chemins.source / "referentiel_machines.db",
            dossier_landing=chemins.landing_sql,
            dossier_bronze=chemins.bronze_sql,
            dossier_racine=chemins.racine,
        )
        contexte.verifier_timeout()
        resultat_machines = charger_silver_machines_depuis_bronze(
            info_sql,
            chemin_bd=chemins.db,
            dossier_racine=chemins.racine,
            run_id=contexte.run_id,
        )
        contexte.verifier_timeout()
        enrichissement = enrichir_et_verifier_vue_sql(
            chemin_bd=chemins.db,
            lever_si_machine_absente=True,
        )
        contexte.verifier_timeout()
        modifications_machines = (
            int(resultat_machines.get("insertions_machines", 0))
            + int(resultat_machines.get("mises_a_jour_machines", 0))
        )
        export_inc = exporter_silver_et_bilan_incremental(
            resume_inc,
            chemin_bd=chemins.db,
            chemin_regles=chemins.regles,
            chemin_csv_silver=chemins.silver / "releves_silver.csv",
            chemin_bilan_silver=chemins.bilan_silver,
            chemin_csv_enrichi=chemins.silver / "releves_silver_enrichis.csv",
            chemin_bilan_anomalies=chemins.bilan_anomalies,
            chemin_bilan_incremental=chemins.bilan_incremental,
            dossier_racine=chemins.racine,
            modifications_machines=modifications_machines,
        )

        lignes_traitees = int(resume_inc["nb_releves_lus"]) + int(resultat_machines["total_silver_machines"])
        contexte.ajouter_lignes(lignes_traitees)
        return {
            "statut_traitement": resume_inc["statut_traitement"],
            "nb_releves_lus": resume_inc["nb_releves_lus"],
            "nb_releves_inseres": resume_inc["nb_releves_inseres"],
            "nb_releves_mis_a_jour": resume_inc["nb_releves_mis_a_jour"],
            "nb_fichiers_nouveaux": resume_inc["nb_fichiers_nouveaux"],
            "nb_fichiers_deja_charges": resume_inc["nb_fichiers_deja_charges"],
            "nb_machines": resultat_machines["total_silver_machines"],
            "nb_releves_vue": enrichissement["nb_releves_vue"],
            "nb_machines_sans_correspondance": enrichissement["nb_machines_sans_correspondance"],
            "resume_incremental": resume_inc,
            "export_incremental": export_inc,
        }

    def etape_gold(contexte: ContexteEtape) -> dict:
        validation = contexte.resultats_precedents["validation"]
        silver = contexte.resultats_precedents["silver"]
        bilan_qualite = validation["bilan_qualite"]
        resume_inc = silver["resume_incremental"]

        contexte.verifier_timeout()
        indicateurs = produire_indicateurs_gold(chemin_bd=chemins.db)
        contexte.verifier_timeout()
        alertes = produire_alertes_gold(chemin_bd=chemins.db)
        contexte.verifier_timeout()
        ligne_qualite = produire_qualite_gold(
            bilan_qualite,
            resume_incremental=resume_inc,
            run_id=contexte.run_id,
            chemin_bd=chemins.db,
        )
        contexte.verifier_timeout()
        bilan_gold = exporter_tables_gold(
            bilan_qualite,
            resume_incremental=resume_inc,
            run_id=contexte.run_id,
            chemin_bd=chemins.db,
            chemin_regles=chemins.regles,
            dossier_gold=chemins.gold,
            chemin_bilan_gold=chemins.bilan_gold,
        )

        contexte.ajouter_lignes(int(indicateurs["total_releves"]))
        return {
            "nb_jours_agreges": indicateurs["nb_jours_agreges"],
            "total_releves": indicateurs["total_releves"],
            "nb_releves_a_surveiller": indicateurs["nb_releves_a_surveiller"],
            "alertes": alertes,
            "ligne_qualite": ligne_qualite,
            "bilan_gold": {
                "nb_releves_silver": bilan_gold["nb_releves_silver"],
                "nb_alertes_actives": bilan_gold["nb_alertes_actives"],
                "nb_alertes_resolues": bilan_gold["nb_alertes_resolues"],
                "nb_jours_agreges": bilan_gold["nb_jours_agreges"],
                "chemin_bilan": _relatif_ou_absolu(chemins.bilan_gold, chemins.racine),
            },
        }

    def etape_alertes(contexte: ContexteEtape) -> dict:
        contexte.verifier_timeout()
        notifications_alertes = notifier_alertes_actives(
            chemins.db,
            run_id=contexte.run_id,
        )
        contexte.verifier_timeout()
        connexion = ouvrir_connexion(chemins.db)
        try:
            comptes = connexion.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    COALESCE(SUM(CASE WHEN etat_alerte = 'ACTIVE' THEN 1 ELSE 0 END), 0) AS actives,
                    COALESCE(SUM(CASE WHEN etat_alerte = 'RESOLUE' THEN 1 ELSE 0 END), 0) AS resolues
                FROM gold_alertes
                """
            ).fetchone()
        finally:
            fermer_connexion(connexion)

        total = int(comptes["total"])
        actives = int(comptes["actives"])
        resolues = int(comptes["resolues"])
        contexte.ajouter_lignes(total)
        contexte.journaler(
            "alertes consolidées",
            total=total,
            actives=actives,
            resolues=resolues,
            notifications_creees=notifications_alertes["nb_notifications_creees"],
        )
        return {
            "nb_alertes_total": total,
            "nb_alertes_actives": actives,
            "nb_alertes_resolues": resolues,
            "nb_alertes_resolues_lot": contexte.resultats_precedents["gold"]["alertes"]["nb_alertes_resolues_lot"],
            "notifications_alertes": notifications_alertes,
        }

    return [
        _definition("landing", 10, etape_landing),
        _definition("bronze", 20, etape_bronze),
        _definition("validation", 30, etape_validation),
        _definition("silver", 40, etape_silver),
        _definition("gold", 50, etape_gold),
        _definition("alertes", 60, etape_alertes),
    ]


def _construire_etape_backfill(mode: str, chemins: CheminsPipeline) -> list[DefinitionEtape]:
    """Construit le mode backfill correspondant, sans ingestion ni revalidation."""

    def etape_gold(contexte: ContexteEtape) -> dict:
        if mode == MODE_BACKFILL_DATES:
            contexte.verifier_timeout()
            resultat = recalculer_plage(
                contexte.parametres["date_debut"],
                contexte.parametres["date_fin"],
                chemin_bd=chemins.db,
            )
        else:
            contexte.verifier_timeout()
            resultat = recalculer_jours_manquants(
                chemin_bd=chemins.db,
                avant_lot=lambda _lot: contexte.verifier_timeout(),
            )

        contexte.verifier_timeout()
        ecrire_json_atomique(chemins.bilan_backfill, {"run_id": contexte.run_id, **resultat})
        lignes = int(resultat.get("nb_lignes") or 0)
        contexte.ajouter_lignes(max(0, lignes))
        contexte.journaler("backfill Gold terminé", scenario=resultat["scenario"], nb_lignes=lignes)
        return resultat

    return [_definition("gold", 10, etape_gold)]


def _construire_etape_reprocess(mode: str, chemins: CheminsPipeline) -> list[DefinitionEtape]:
    """Construit le reprocessing de quarantaine sans modifier les fichiers rejetés."""

    def etape_validation(contexte: ContexteEtape) -> dict:
        params = contexte.parametres
        options = {"scenario": mode}
        if mode == MODE_REPROCESS_CATEGORIE:
            options["categorie"] = params["categorie"]
        else:
            if "nom_fichier" in params:
                options["nom_fichier"] = params["nom_fichier"]
            if "sha256" in params:
                options["sha256"] = params["sha256"]

        contexte.verifier_timeout()
        resultat = retraiter_quarantaine(
            dossier_quarantaine=chemins.quarantaine,
            dossier_racine=chemins.racine,
            chemin_contrat=chemins.contrat,
            avant_fichier=lambda _fichier: contexte.verifier_timeout(),
            **options,
        )
        contexte.verifier_timeout()
        nb_releves_traites = sum(
            int(r.get("nb_releves") or 0)
            for r in resultat["resultats"]
            if r.get("nb_releves") is not None
        )
        resultat["nb_releves_traites"] = nb_releves_traites
        ecrire_json_atomique(chemins.bilan_reprocessing, {"run_id": contexte.run_id, **resultat})
        contexte.ajouter_lignes(nb_releves_traites)
        contexte.journaler(
            "reprocessing de quarantaine terminé",
            selectionnes=resultat["nb_selectionnes"],
            devenus_valides=resultat["devenu_valide"],
        )
        return resultat

    return [_definition("validation", 10, etape_validation)]


def construire_definitions_pipeline(
    mode: str,
    chemins: CheminsPipeline | None = None,
) -> list[DefinitionEtape]:
    """Retourne les définitions d'étapes du mode demandé."""
    if mode not in MODES_PIPELINE:
        raise ValueError(f"Mode de pipeline inconnu : {mode!r}")
    chemins = chemins or CheminsPipeline()
    if mode == MODE_COMPLET:
        return _construire_etapes_complete(chemins)
    if mode in (MODE_BACKFILL_DATES, MODE_BACKFILL_MANQUANTS):
        return _construire_etape_backfill(mode, chemins)
    return _construire_etape_reprocess(mode, chemins)


def executer_pipeline(
    mode: str,
    parametres: dict | None = None,
    *,
    chemins: CheminsPipeline | None = None,
    utilisateur: str | None = None,
    en_arriere_plan: bool = False,
    run_id: str | None = None,
    notifier_erreur=None,
) -> dict:
    """Valide puis exécute un mode du pipeline unique.

    En mode synchrone, retourne le résultat complet de l'exécuteur. En mode
    arrière-plan, retourne immédiatement ``run_id`` et l'objet ``thread`` afin
    que la future interface puisse suivre l'exécution sans créer un second
    mécanisme parallèle.
    """
    chemins = chemins or CheminsPipeline()
    params_valides = valider_parametres_mode(
        mode,
        parametres,
        dossier_quarantaine=chemins.quarantaine,
    )
    definitions = construire_definitions_pipeline(mode, chemins)

    if notifier_erreur is None:
        def notifier_erreur(evenement: dict) -> dict:
            return notifier_erreur_etape(evenement, chemin_bd=chemins.db)

    if en_arriere_plan:
        rid, thread = demarrer_run_arriere_plan(
            definitions,
            run_id=run_id,
            chemin_bd=chemins.db,
            type_execution=mode,
            utilisateur=utilisateur,
            parametres=params_valides,
            notifier_erreur=notifier_erreur,
        )
        return {
            "run_id": rid,
            "statut": "en_cours",
            "thread": thread,
            "parametres": params_valides,
        }

    resultat = executer_run(
        definitions,
        run_id=run_id,
        chemin_bd=chemins.db,
        type_execution=mode,
        utilisateur=utilisateur,
        parametres=params_valides,
        notifier_erreur=notifier_erreur,
    )
    resultat["parametres"] = params_valides
    return resultat


def lire_execution_pipeline(chemins: CheminsPipeline, run_id: str) -> dict | None:
    """Lit un run et ses étapes pour les tests ou la future interface."""
    return lire_run_et_etapes(chemins.db, run_id)
