"""Requêtes du dashboard, reprises de ``metabase/cards/`` quand elles existent.

Provenance des requêtes (projet original, en lecture seule) :

- ``executions_par_statut`` : carte 40 « Runs par statut », reprise verbatim.
- ``rejets_par_categorie`` : carte 52 « Erreurs de quarantaine par type », reprise
  verbatim (agrégat sur le dernier run de validation consigné dans ``gold_qualite``).
- ``alertes_par_type`` : carte 46 « Alertes par type de risque », reprise verbatim.
- ``sante_par_type`` : carte 48 « Taux de risque par type de produit », adaptée pour
  ne retenir que les colonnes utiles au graphique ; la table ``gold_sante_par_type``
  existe bien dans le schéma réel.
- ``lignes_par_jour`` : aucune carte Metabase ne la couvre ; écrite d'après le
  schéma réel de ``gold_qualite``. Les seules lignes rejetées mesurées en base sont
  les doublons écartés lors de la validation : les fichiers invalides sont rejetés
  en entier (voir le graphique « fichiers rejetés par catégorie »).
- ``duree_runs`` : aucune carte ne convient (les cartes 41/42 s'appuient sur
  ``dag_id``, héritage d'Airflow) ; écrite d'après le schéma réel de
  ``pipeline_runs``.
"""

import sqlite3
from pathlib import Path
from urllib.parse import quote

LIMITE_RUNS_DUREE = 60

SQL_EXECUTIONS_PAR_STATUT = """
SELECT statut, COUNT(*) AS nb_runs
FROM pipeline_runs
GROUP BY statut
ORDER BY nb_runs DESC
"""

SQL_LIGNES_PAR_JOUR = """
SELECT date(date_execution) AS jour,
       SUM(nb_releves_acceptes) AS lignes_valides,
       SUM(nb_doublons) AS lignes_rejetees
FROM gold_qualite
GROUP BY jour
ORDER BY jour
"""

SQL_REJETS_PAR_CATEGORIE = """
WITH dernier AS (
  SELECT * FROM gold_qualite
  ORDER BY date_execution DESC
  LIMIT 1
)
SELECT 'schema_drift' AS categorie, nb_erreurs_schema_drift AS nb_fichiers FROM dernier
UNION ALL
SELECT 'syntaxe_json', nb_erreurs_syntaxe_json FROM dernier
UNION ALL
SELECT 'type', nb_erreurs_type FROM dernier
UNION ALL
SELECT 'valeurs_manquantes', nb_erreurs_valeurs_manquantes FROM dernier
UNION ALL
SELECT 'fichier_vide', nb_erreurs_fichier_vide FROM dernier
"""

SQL_ALERTES_PAR_TYPE = """
SELECT 'thermique' AS type_risque, SUM(risque_thermique) AS nb_alertes
FROM gold_alertes WHERE etat_alerte = 'ACTIVE'
UNION ALL
SELECT 'puissance', SUM(risque_puissance)
FROM gold_alertes WHERE etat_alerte = 'ACTIVE'
UNION ALL
SELECT 'surcharge', SUM(risque_surcharge)
FROM gold_alertes WHERE etat_alerte = 'ACTIVE'
UNION ALL
SELECT 'usure', SUM(risque_usure)
FROM gold_alertes WHERE etat_alerte = 'ACTIVE'
"""

SQL_SANTE_PAR_TYPE = """
SELECT type_produit, nb_releves_normaux, nb_releves_a_surveiller
FROM gold_sante_par_type
ORDER BY type_produit
"""

SQL_DUREE_RUNS = """
SELECT date_debut, type_execution, statut, duree_s
FROM pipeline_runs
WHERE duree_s IS NOT NULL
ORDER BY date_debut DESC
LIMIT ?
"""


def _ouvrir_lecture(chemin_bd: Path | str) -> sqlite3.Connection:
    """Ouvre la base en lecture seule : le dashboard ne modifie jamais rien."""
    chemin = Path(chemin_bd).absolute().as_posix()
    uri = "file:" + quote(chemin, safe="/:") + "?mode=ro"
    connexion = sqlite3.connect(uri, uri=True, timeout=30)
    connexion.row_factory = sqlite3.Row
    return connexion


def _series_simples(lignes, colonne_label, colonne_valeur) -> dict:
    """Transforme des lignes SQL en ``labels``/``valeurs`` directement traçables."""
    return {
        "labels": [str(ligne[colonne_label]) for ligne in lignes],
        "valeurs": [ligne[colonne_valeur] or 0 for ligne in lignes],
    }


def donnees_dashboard(chemin_bd: Path | str) -> dict:
    """Assemble les six jeux de données des graphiques du dashboard."""
    connexion = _ouvrir_lecture(chemin_bd)
    try:
        statuts = connexion.execute(SQL_EXECUTIONS_PAR_STATUT).fetchall()

        lignes_jour = connexion.execute(SQL_LIGNES_PAR_JOUR).fetchall()

        categories = [
            ligne
            for ligne in connexion.execute(SQL_REJETS_PAR_CATEGORIE).fetchall()
            if ligne["nb_fichiers"]
        ]

        alertes = [
            ligne
            for ligne in connexion.execute(SQL_ALERTES_PAR_TYPE).fetchall()
            if ligne["nb_alertes"]
        ]

        sante = connexion.execute(SQL_SANTE_PAR_TYPE).fetchall()

        durees = connexion.execute(SQL_DUREE_RUNS, (LIMITE_RUNS_DUREE,)).fetchall()
    finally:
        connexion.close()

    return {
        "executions_par_statut": _series_simples(statuts, "statut", "nb_runs"),
        "lignes_par_jour": {
            "labels": [str(ligne["jour"]) for ligne in lignes_jour],
            "valides": [ligne["lignes_valides"] or 0 for ligne in lignes_jour],
            "rejetees": [ligne["lignes_rejetees"] or 0 for ligne in lignes_jour],
        },
        "rejets_par_categorie": _series_simples(categories, "categorie", "nb_fichiers"),
        "alertes_par_type": _series_simples(alertes, "type_risque", "nb_alertes"),
        "sante_par_type": {
            "labels": [str(ligne["type_produit"]) for ligne in sante],
            "normaux": [ligne["nb_releves_normaux"] or 0 for ligne in sante],
            "a_surveiller": [ligne["nb_releves_a_surveiller"] or 0 for ligne in sante],
        },
        "duree_runs": {
            "labels": [str(ligne["date_debut"])[:19] for ligne in reversed(durees)],
            "valeurs": [round(ligne["duree_s"], 2) for ligne in reversed(durees)],
            "statuts": [ligne["statut"] for ligne in reversed(durees)],
            "types": [ligne["type_execution"] or "manuel" for ligne in reversed(durees)],
        },
    }
