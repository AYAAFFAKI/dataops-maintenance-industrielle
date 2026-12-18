"""Orchestrateur maison du pipeline batch local.

L'exécution est volontairement séquentielle : une étape à la fois, dans un
thread d'arrière-plan unique pour ne pas bloquer Flask. Les retries utilisent
un backoff exponentiel et les timeouts sont coopératifs : la fonction de
l'étape appelle ``contexte.verifier_timeout()`` entre deux fichiers, deux lots
ou après une opération critique. Le moteur ne tue jamais un thread Python et
n'interrompt donc jamais brutalement une transaction SQLite.
"""

import json
import logging
import re
import threading
import time
import traceback
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from app.config import (
    CHEMIN_BD_DEFAUT,
    DAG_ID_PIPELINE,
    DELAI_INITIAL_RETRY_S,
    MAX_TENTATIVES_DEFAUT,
    SLA_RUN_DEFAUT_S,
    TIMEOUT_ETAPE_DEFAUT_S,
)
from app.database import fermer_connexion, identifiant_sql, ouvrir_connexion, transaction
from scripts.dataops_lib import maintenant_utc

STATUT_EN_ATTENTE = "en_attente"
STATUT_EN_COURS = "en_cours"
STATUT_REUSSIE = "reussie"
STATUT_ECHOUEE = "echouee"
STATUT_REESSAI = "reessai"
STATUT_IGNOREE = "ignoree"
STATUT_QUARANTAINE = "quarantaine"

STATUT_RUN_EN_COURS = "en_cours"
STATUT_RUN_SUCCES = "succes"
STATUT_RUN_SUCCES_HORS_SLA = "succes_hors_sla"
STATUT_RUN_ECHEC = "echec"

_ETATS_FINAUX_ETAPE = {STATUT_REUSSIE, STATUT_QUARANTAINE}
_COLONNES_ETAPE_MODIFIABLES = {
    "statut",
    "tentative",
    "max_tentatives",
    "date_debut",
    "date_fin",
    "duree_s",
    "lignes_traitees",
    "message_erreur",
    "logs",
}
_COLONNES_RUN_MODIFIABLES = {
    "date_fin",
    "statut",
    "duree_s",
    "nb_lignes",
    "details",
    "type_execution",
    "utilisateur",
    "sla_respecte",
}

_VERROU_RUN_ACTIF = threading.Lock()
_RUN_ACTIF: str | None = None
_JOURNAL = logging.getLogger(__name__)


class TimeoutEtape(TimeoutError):
    """Timeout coopératif détecté à un point sûr de l'étape."""


class RunDejaActif(RuntimeError):
    """Un second lancement est refusé tant qu'un run est actif."""


@dataclass(frozen=True)
class DefinitionEtape:
    """Définition statique d'une étape de pipeline."""

    nom: str
    ordre: int
    fonction: Callable[["ContexteEtape"], dict | None]
    max_tentatives: int = MAX_TENTATIVES_DEFAUT
    delai_initial_s: float = DELAI_INITIAL_RETRY_S
    timeout_s: float = TIMEOUT_ETAPE_DEFAUT_S


@dataclass
class ContexteEtape:
    """Contexte passé à la fonction métier d'une étape.

    ``journaler`` ajoute un événement horodaté persisté dans ``etapes_run``.
    ``verifier_timeout`` doit être appelé régulièrement par l'étape, notamment
    avant de commencer un nouveau fichier ou un nouveau lot d'écriture.
    """

    run_id: str
    nom_etape: str
    tentative: int
    echeance_monotonic: float
    timeout_s: float
    chemin_bd: Path
    parametres: dict
    resultats_precedents: dict
    journal: list[dict] = field(default_factory=list)
    lignes_traitees: int | None = None

    def ajouter_lignes(self, nombre: int) -> None:
        """Ajoute des lignes au compteur de la tentative courante."""
        if nombre < 0:
            raise ValueError("Le nombre de lignes ajoutées ne peut pas être négatif")
        self.lignes_traitees = (self.lignes_traitees or 0) + nombre

    def temps_restant_s(self) -> float:
        """Retourne le temps restant avant l'échéance de la tentative."""
        return self.echeance_monotonic - time.monotonic()

    def verifier_timeout(self) -> None:
        """Lève ``TimeoutEtape`` si l'échéance coopérative est dépassée."""
        restant = self.temps_restant_s()
        if restant <= 0:
            raise TimeoutEtape(
                f"Timeout coopératif de l'étape '{self.nom_etape}' "
                f"après {self.timeout_s:.3f}s (tentative {self.tentative})"
            )

    def journaler(self, message: str, **champs) -> None:
        """Ajoute un événement JSON simple au journal persisté de l'étape."""
        self.journal.append({
            "ts": maintenant_utc(),
            "tentative": self.tentative,
            "message": message,
            **champs,
        })


def generer_run_id(type_execution: str) -> str:
    """Génère un identifiant de run unique, lisible et portable."""
    type_sur = re.sub(r"[^A-Za-z0-9_-]+", "_", type_execution).strip("_") or "run"
    horodatage = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    return f"{type_sur}__{horodatage}__{uuid.uuid4().hex[:10]}"


def _reserver_run(run_id: str) -> None:
    """Réserve le verrou logique du run actif."""
    global _RUN_ACTIF
    with _VERROU_RUN_ACTIF:
        if _RUN_ACTIF is not None:
            raise RunDejaActif(f"Un run est déjà actif : {_RUN_ACTIF}")
        _RUN_ACTIF = run_id


def _liberer_run(run_id: str) -> None:
    """Libère le verrou logique du run actif."""
    global _RUN_ACTIF
    with _VERROU_RUN_ACTIF:
        if _RUN_ACTIF == run_id:
            _RUN_ACTIF = None


def run_actif() -> str | None:
    """Retourne l'identifiant du run actuellement actif, ou ``None``."""
    with _VERROU_RUN_ACTIF:
        return _RUN_ACTIF


def _valider_definitions(definitions: list[DefinitionEtape]) -> list[DefinitionEtape]:
    """Vérifie la cohérence des définitions et les trie par ordre."""
    if not definitions:
        raise ValueError("Au moins une étape est requise pour un run")
    noms = [d.nom for d in definitions]
    ordres = [d.ordre for d in definitions]
    if len(noms) != len(set(noms)):
        raise ValueError("Deux étapes ne peuvent pas porter le même nom")
    if len(ordres) != len(set(ordres)):
        raise ValueError("Deux étapes ne peuvent pas avoir le même ordre")
    for definition in definitions:
        if definition.max_tentatives < 1:
            raise ValueError(f"max_tentatives invalide pour l'étape {definition.nom}")
        if definition.timeout_s <= 0:
            raise ValueError(f"timeout invalide pour l'étape {definition.nom}")
        if definition.delai_initial_s < 0:
            raise ValueError(f"délai de retry invalide pour l'étape {definition.nom}")
    return sorted(definitions, key=lambda d: d.ordre)


def _json_sur(valeur) -> str:
    """Sérialise en JSON en convertissant les objets non JSON en texte."""
    return json.dumps(valeur, ensure_ascii=False, default=str)


def _mettre_a_jour_etape(connexion, run_id: str, nom_etape: str, **champs) -> None:
    """Met à jour une ligne ``etapes_run`` avec des colonnes strictement contrôlées."""
    if not champs:
        return
    for nom in champs:
        if nom not in _COLONNES_ETAPE_MODIFIABLES:
            raise ValueError(f"Colonne etapes_run non autorisée : {nom}")
    affectations = ", ".join(identifiant_sql(nom) + " = ?" for nom in champs)
    valeurs = tuple(champs.values()) + (run_id, nom_etape)
    with transaction(connexion):
        connexion.execute(
            "UPDATE etapes_run SET " + affectations + " WHERE run_id = ? AND nom_etape = ?",
            valeurs,
        )


def _mettre_a_jour_run(connexion, run_id: str, **champs) -> None:
    """Met à jour la ligne ``pipeline_runs`` du run."""
    if not champs:
        return
    for nom in champs:
        if nom not in _COLONNES_RUN_MODIFIABLES:
            raise ValueError(f"Colonne pipeline_runs non autorisée : {nom}")
    affectations = ", ".join(identifiant_sql(nom) + " = ?" for nom in champs)
    valeurs = tuple(champs.values()) + (run_id, DAG_ID_PIPELINE)
    with transaction(connexion):
        connexion.execute(
            "UPDATE pipeline_runs SET " + affectations + " WHERE run_id = ? AND dag_id = ?",
            valeurs,
        )


def _initialiser_run(
    connexion,
    run_id: str,
    type_execution: str,
    utilisateur: str | None,
    parametres: dict,
    definitions: list[DefinitionEtape],
) -> None:
    """Crée la ligne du run et les étapes en attente dans une transaction courte."""
    details = {"parametres": parametres}
    with transaction(connexion):
        connexion.execute(
            """
            INSERT INTO pipeline_runs
                (run_id, dag_id, date_debut, statut, details, type_execution, utilisateur)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                DAG_ID_PIPELINE,
                maintenant_utc(),
                STATUT_RUN_EN_COURS,
                _json_sur(details),
                type_execution,
                utilisateur,
            ),
        )
        connexion.executemany(
            """
            INSERT INTO etapes_run
                (run_id, nom_etape, ordre, statut, max_tentatives)
            VALUES (?, ?, ?, ?, ?)
            """,
            [
                (run_id, d.nom, d.ordre, STATUT_EN_ATTENTE, d.max_tentatives)
                for d in definitions
            ],
        )


def _executer_etape(
    connexion,
    definition: DefinitionEtape,
    *,
    run_id: str,
    chemin_bd: Path,
    parametres: dict,
    resultats_precedents: dict,
    pause: Callable[[float], None],
) -> tuple[bool, dict]:
    """Exécute une étape avec retry et timeout coopératif."""
    journal_cumul: list[dict] = []

    for tentative in range(1, definition.max_tentatives + 1):
        debut_iso = maintenant_utc()
        debut_monotonic = time.monotonic()
        echeance = debut_monotonic + definition.timeout_s
        contexte = ContexteEtape(
            run_id=run_id,
            nom_etape=definition.nom,
            tentative=tentative,
            echeance_monotonic=echeance,
            timeout_s=definition.timeout_s,
            chemin_bd=chemin_bd,
            parametres=parametres,
            resultats_precedents=resultats_precedents,
            journal=journal_cumul,
        )
        _mettre_a_jour_etape(
            connexion,
            run_id,
            definition.nom,
            statut=STATUT_EN_COURS,
            tentative=tentative,
            max_tentatives=definition.max_tentatives,
            date_debut=debut_iso,
            date_fin=None,
            duree_s=None,
            message_erreur=None,
            logs=_json_sur(journal_cumul),
        )

        try:
            resultat = definition.fonction(contexte)
            contexte.verifier_timeout()
            if resultat is None:
                resultat = {}
            if not isinstance(resultat, dict):
                raise TypeError(
                    f"La fonction de l'étape '{definition.nom}' doit retourner un dict ou None"
                )
            statut_final = resultat.get("statut", STATUT_REUSSIE)
            if statut_final not in _ETATS_FINAUX_ETAPE:
                raise ValueError(
                    f"Statut retourné invalide pour l'étape '{definition.nom}' : {statut_final}"
                )
            if resultat.get("lignes_traitees") is None and contexte.lignes_traitees is not None:
                resultat["lignes_traitees"] = contexte.lignes_traitees
            fin_monotonic = time.monotonic()
            contexte.journaler("étape terminée", statut=statut_final)
            _mettre_a_jour_etape(
                connexion,
                run_id,
                definition.nom,
                statut=statut_final,
                tentative=tentative,
                date_fin=maintenant_utc(),
                duree_s=round(fin_monotonic - debut_monotonic, 3),
                lignes_traitees=resultat.get("lignes_traitees"),
                message_erreur=None,
                logs=_json_sur(journal_cumul),
            )
            return True, resultat

        except Exception as exc:
            fin_monotonic = time.monotonic()
            est_timeout = isinstance(exc, TimeoutEtape)
            message = str(exc) or exc.__class__.__name__
            contexte.journaler(
                "échec de tentative",
                erreur=message,
                type_erreur=exc.__class__.__name__,
                timeout=est_timeout,
            )
            if tentative < definition.max_tentatives:
                _mettre_a_jour_etape(
                    connexion,
                    run_id,
                    definition.nom,
                    statut=STATUT_REESSAI,
                    tentative=tentative,
                    date_fin=maintenant_utc(),
                    duree_s=round(fin_monotonic - debut_monotonic, 3),
                    lignes_traitees=contexte.lignes_traitees,
                    message_erreur=message,
                    logs=_json_sur(journal_cumul),
                )
                # tentative=1 -> delai_initial ; tentative=2 -> 2x ; tentative=3 -> 4x.
                pause(definition.delai_initial_s * (2 ** (tentative - 1)))
                continue

            _mettre_a_jour_etape(
                connexion,
                run_id,
                definition.nom,
                statut=STATUT_ECHOUEE,
                tentative=tentative,
                date_fin=maintenant_utc(),
                duree_s=round(fin_monotonic - debut_monotonic, 3),
                lignes_traitees=contexte.lignes_traitees,
                message_erreur=message,
                logs=_json_sur(journal_cumul),
            )
            return False, {
                "erreur": message,
                "type_erreur": exc.__class__.__name__,
                "timeout": est_timeout,
                "tentatives": tentative,
            }

    return False, {"erreur": "échec inattendu", "type_erreur": "RuntimeError", "timeout": False, "tentatives": 0}


def _executer_run_impl(
    connexion,
    run_id: str,
    definitions: list[DefinitionEtape],
    *,
    chemin_bd: Path,
    type_execution: str,
    utilisateur: str | None,
    parametres: dict | None,
    sla_s: float,
    notifier_erreur: Callable[[dict], None] | None,
    pause: Callable[[float], None],
) -> dict:
    """Implémentation synchrone de l'exécution, le verrou étant déjà réservé."""
    definitions = _valider_definitions(definitions)
    parametres = dict(parametres or {})
    debut_monotonic = time.monotonic()
    _initialiser_run(connexion, run_id, type_execution, utilisateur, parametres, definitions)

    resultats: dict[str, dict] = {}
    erreur_run: dict | None = None
    erreur_notification: str | None = None

    for index, definition in enumerate(definitions):
        reussie, resultat = _executer_etape(
            connexion,
            definition,
            run_id=run_id,
            chemin_bd=chemin_bd,
            parametres=parametres,
            resultats_precedents=resultats,
            pause=pause,
        )
        if reussie:
            resultats[definition.nom] = resultat
            continue

        erreur_run = {"etape": definition.nom, **resultat}
        for definition_suivante in definitions[index + 1:]:
            _mettre_a_jour_etape(
                connexion,
                run_id,
                definition_suivante.nom,
                statut=STATUT_IGNOREE,
                message_erreur=(
                    f"Étape ignorée après l'échec définitif de '{definition.nom}'"
                ),
                logs=_json_sur([]),
            )
        if notifier_erreur is not None:
            try:
                notifier_erreur({
                    "run_id": run_id,
                    "type_execution": type_execution,
                    "utilisateur": utilisateur,
                    "nom_etape": definition.nom,
                    "message": resultat["erreur"],
                    "tentatives": resultat["tentatives"],
                    "timeout": resultat["timeout"],
                    "parametres": parametres,
                })
            except Exception as exc_notif:  # la notification ne doit pas masquer l'échec métier
                erreur_notification = str(exc_notif)
        break

    duree_totale = time.monotonic() - debut_monotonic
    sla_respecte = duree_totale <= sla_s
    if erreur_run is not None:
        statut_run = STATUT_RUN_ECHEC
    elif sla_respecte:
        statut_run = STATUT_RUN_SUCCES
    else:
        statut_run = STATUT_RUN_SUCCES_HORS_SLA

    nb_lignes = sum(
        int(res.get("lignes_traitees") or 0)
        for res in resultats.values()
        if isinstance(res.get("lignes_traitees") or 0, int)
    )
    details = {
        "parametres": parametres,
        "resultats": resultats,
        "sla": {
            "respecte": sla_respecte,
            "duree_s": round(duree_totale, 3),
            "seuil_duree_s": sla_s,
        },
    }
    if erreur_run is not None:
        details["erreur"] = erreur_run
    if erreur_notification is not None:
        details["erreur_notification"] = erreur_notification

    _mettre_a_jour_run(
        connexion,
        run_id,
        date_fin=maintenant_utc(),
        statut=statut_run,
        duree_s=round(duree_totale, 3),
        nb_lignes=nb_lignes,
        details=_json_sur(details),
        sla_respecte=1 if sla_respecte else 0,
    )

    return {
        "run_id": run_id,
        "statut": statut_run,
        "duree_s": round(duree_totale, 3),
        "sla_respecte": sla_respecte,
        "nb_lignes": nb_lignes,
        "erreur": erreur_run,
        "resultats": resultats,
    }


def executer_run(
    definitions: list[DefinitionEtape],
    *,
    run_id: str | None = None,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    type_execution: str = "complete",
    utilisateur: str | None = None,
    parametres: dict | None = None,
    sla_s: float = SLA_RUN_DEFAUT_S,
    notifier_erreur: Callable[[dict], None] | None = None,
    pause: Callable[[float], None] = time.sleep,
) -> dict:
    """Exécute un run synchronement en respectant le verrou de run unique."""
    chemin_bd = Path(chemin_bd)
    run_id = run_id or generer_run_id(type_execution)
    _reserver_run(run_id)
    connexion = None
    try:
        connexion = ouvrir_connexion(chemin_bd)
        return _executer_run_impl(
            connexion,
            run_id,
            definitions,
            chemin_bd=chemin_bd,
            type_execution=type_execution,
            utilisateur=utilisateur,
            parametres=parametres,
            sla_s=sla_s,
            notifier_erreur=notifier_erreur,
            pause=pause,
        )
    finally:
        fermer_connexion(connexion)
        _liberer_run(run_id)


def demarrer_run_arriere_plan(
    definitions: list[DefinitionEtape],
    *,
    run_id: str | None = None,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    type_execution: str = "complete",
    utilisateur: str | None = None,
    parametres: dict | None = None,
    sla_s: float = SLA_RUN_DEFAUT_S,
    notifier_erreur: Callable[[dict], None] | None = None,
) -> tuple[str, threading.Thread]:
    """Démarre le run dans un thread unique et retourne ``(run_id, thread)``."""
    chemin_bd = Path(chemin_bd)
    run_id = run_id or generer_run_id(type_execution)
    _reserver_run(run_id)

    def cible() -> None:
        connexion = None
        try:
            connexion = ouvrir_connexion(chemin_bd)
            thread.resultat_execution = _executer_run_impl(
                connexion,
                run_id,
                definitions,
                chemin_bd=chemin_bd,
                type_execution=type_execution,
                utilisateur=utilisateur,
                parametres=parametres,
                sla_s=sla_s,
                notifier_erreur=notifier_erreur,
                pause=time.sleep,
            )
        except Exception as exc:  # conserve l'erreur pour les tests et les logs serveur
            thread.erreur_execution = exc
            thread.trace_execution = traceback.format_exc()
            _JOURNAL.exception("Erreur interne du run %s", run_id)
        finally:
            fermer_connexion(connexion)
            _liberer_run(run_id)

    thread = threading.Thread(
        target=cible,
        name=f"pipeline-{run_id}",
        daemon=True,
    )
    try:
        thread.start()
    except Exception:
        _liberer_run(run_id)
        raise
    return run_id, thread


def lire_run_et_etapes(chemin_bd: Path | str, run_id: str) -> dict | None:
    """Lit un run et ses étapes, sans exposer d'objet connexion à l'appelant."""
    connexion = ouvrir_connexion(chemin_bd)
    try:
        run = connexion.execute(
            "SELECT * FROM pipeline_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        if run is None:
            return None
        etapes = connexion.execute(
            "SELECT * FROM etapes_run WHERE run_id = ? ORDER BY ordre",
            (run_id,),
        ).fetchall()
        return {"run": dict(run), "etapes": [dict(e) for e in etapes]}
    finally:
        fermer_connexion(connexion)
