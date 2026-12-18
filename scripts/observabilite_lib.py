"""Utilitaires d'observabilité du pipeline batch local.

Ce module conserve uniquement les fonctions réutilisables sans service externe :
mesure de durée, évaluation du SLA, audit dans ``pipeline_runs`` et nettoyage
des fichiers temporaires. Toutes les opérations restent internes à l'application.
"""

from datetime import datetime, timezone
from pathlib import Path

from scripts.backfill_lib import enregistrer_run
from scripts.base_donnees import CHEMIN_BD_DEFAUT
from scripts.dataops_lib import maintenant_utc

STATUT_SUCCES = "succes"
STATUT_HORS_SLA = "succes_hors_sla"
STATUT_ECHEC = "echec"


def _en_datetime(valeur) -> datetime:
    """Convertit une chaîne ISO-8601 ou un datetime en datetime conscient du fuseau."""
    if isinstance(valeur, datetime):
        dt = valeur
    else:
        dt = datetime.fromisoformat(str(valeur))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def duree_depuis(debut, maintenant: datetime | None = None) -> float:
    """Retourne le nombre de secondes écoulées depuis ``debut``."""
    fin = maintenant or datetime.now(timezone.utc)
    return max((fin - _en_datetime(debut)).total_seconds(), 0.0)


def evaluer_sla(duree_s: float, seuil_duree_s: float,
                fraicheur_s: float | None = None, seuil_fraicheur_s: float | None = None) -> dict:
    """Compare une durée, et optionnellement une fraîcheur, à leurs seuils."""
    depassements = []
    if duree_s > seuil_duree_s:
        depassements.append(f"duree {duree_s:.1f}s > {seuil_duree_s:.0f}s")
    if fraicheur_s is not None and seuil_fraicheur_s is not None and fraicheur_s > seuil_fraicheur_s:
        depassements.append(f"fraicheur {fraicheur_s:.1f}s > {seuil_fraicheur_s:.0f}s")
    return {
        "respecte": not depassements,
        "duree_s": round(duree_s, 2),
        "seuil_duree_s": seuil_duree_s,
        "fraicheur_s": None if fraicheur_s is None else round(fraicheur_s, 2),
        "seuil_fraicheur_s": seuil_fraicheur_s,
        "depassements": depassements,
    }


def auditer_run(run_id: str, dag_id: str, debut, statut: str, nb_lignes: int | None = None,
                details: dict | None = None, chemin_bd=CHEMIN_BD_DEFAUT,
                maintenant: datetime | None = None) -> dict:
    """Écrit ou met à jour la ligne ``pipeline_runs`` de l'exécution."""
    duree = duree_depuis(debut, maintenant)
    debut_iso = _en_datetime(debut).isoformat(timespec="seconds")
    enregistrer_run(chemin_bd, run_id, dag_id, debut_iso, statut, duree, nb_lignes, details)
    return {"run_id": run_id, "dag_id": dag_id, "statut": statut, "duree_s": round(duree, 2)}


def _est_temporaire(nom: str) -> bool:
    """Indique si un nom correspond à un fichier temporaire du projet."""
    return nom.endswith(".tmp") or nom.startswith(".tmp_")


def nettoyer_temporaires(dossiers, age_min_s: float = 600, maintenant: float | None = None) -> dict:
    """Supprime les fichiers temporaires plus vieux que ``age_min_s`` secondes."""
    limite = (maintenant if maintenant is not None else datetime.now(timezone.utc).timestamp()) - age_min_s
    supprimes = []
    for dossier in dossiers:
        dossier = Path(dossier)
        if not dossier.is_dir():
            continue
        for chemin in dossier.rglob("*"):
            if chemin.is_file() and _est_temporaire(chemin.name) and chemin.stat().st_mtime <= limite:
                chemin.unlink()
                supprimes.append(chemin.name)
    return {"nb_supprimes": len(supprimes), "fichiers": sorted(supprimes)}


def construire_alerte(dag_id: str, run_id: str, debut=None, **infos) -> dict:
    """Construit le payload JSON interne d'une alerte d'échec de pipeline."""
    return {
        "type": "echec_pipeline",
        "severite": "ERROR",
        "dag_id": dag_id,
        "run_id": run_id,
        "date_alerte": maintenant_utc(),
        "duree_s": None if debut is None else round(duree_depuis(debut), 2),
        **infos,
    }
