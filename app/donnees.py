"""Accès en lecture seule aux jeux de données de la page « Données ».

Les noms de tables et de colonnes proviennent exclusivement des listes
blanches ci-dessous, établies d'après le schéma réel de ``projet.db`` ; les
valeurs de filtre sont toujours passées en paramètres SQL. Les connexions
SQLite sont ouvertes avec ``mode=ro`` : aucune écriture n'est possible.
"""

import re
import sqlite3
from pathlib import Path
from urllib.parse import quote

from scripts.backfill_lib import lister_quarantaine

TAILLE_PAGE_DEFAUT = 50
TAILLE_PAGE_MAX = 200
SENS_AUTORISES = {"asc", "desc"}

_TYPE_NUMERIQUE = "numerique"
_TYPE_IDENTIFIANT = "identifiant"
_TYPE_DATE = "date"
_TYPE_TEXTE = "texte"


def _colonnes(*colonnes):
    """Construit la liste blanche ``(nom, type d'affichage)`` d'un jeu."""
    return [{"nom": nom, "type": type_affichage} for nom, type_affichage in colonnes]


# Listes blanches établies d'après le schéma réel inspecté dans projet.db.
JEUX_SQL = {
    "silver_lectures": {
        "libelle": "Relevés (Silver)",
        "table": "silver_lectures",
        "colonnes": _colonnes(
            ("udi", _TYPE_IDENTIFIANT),
            ("product_id", _TYPE_IDENTIFIANT),
            ("machine_id", _TYPE_IDENTIFIANT),
            ("type_produit", _TYPE_TEXTE),
            ("date_mesure", _TYPE_DATE),
            ("temperature_air_k", _TYPE_NUMERIQUE),
            ("temperature_process_k", _TYPE_NUMERIQUE),
            ("vitesse_rotation_rpm", _TYPE_NUMERIQUE),
            ("couple_nm", _TYPE_NUMERIQUE),
            ("usure_outil_min", _TYPE_NUMERIQUE),
            ("puissance_w", _TYPE_NUMERIQUE),
            ("statut_sante", _TYPE_TEXTE),
            ("panne_machine", _TYPE_NUMERIQUE),
        ),
        "tri_defaut": ("date_mesure", "desc"),
        "filtres": {
            "machine": {"colonne": "machine_id", "operateur": "eq", "type": "texte", "libelle": "Machine"},
            "type": {"colonne": "type_produit", "operateur": "eq", "type": "texte", "libelle": "Type de produit"},
            "date_debut": {"colonne": "date_mesure", "operateur": "date_min", "type": "date", "libelle": "Du"},
            "date_fin": {"colonne": "date_mesure", "operateur": "date_max", "type": "date", "libelle": "Au"},
            "recherche": {"colonne": "product_id", "operateur": "recherche_id", "type": "texte", "libelle": "Recherche identifiant"},
        },
    },
    "silver_machines": {
        "libelle": "Machines",
        "table": "silver_machines",
        "colonnes": _colonnes(
            ("machine_id", _TYPE_IDENTIFIANT),
            ("nom_machine", _TYPE_TEXTE),
            ("atelier", _TYPE_TEXTE),
            ("emplacement", _TYPE_TEXTE),
            ("date_mise_service", _TYPE_DATE),
        ),
        "tri_defaut": ("machine_id", "asc"),
        "filtres": {
            "atelier": {"colonne": "atelier", "operateur": "eq", "type": "texte", "libelle": "Atelier"},
            "recherche": {"colonne": "nom_machine", "operateur": "like", "type": "texte", "libelle": "Recherche"},
        },
    },
    "gold_stats_journalieres": {
        "libelle": "Statistiques journalières (Gold)",
        "table": "gold_stats_journalieres",
        "colonnes": _colonnes(
            ("date_jour", _TYPE_DATE),
            ("nb_releves", _TYPE_NUMERIQUE),
            ("nb_machines_distinctes", _TYPE_NUMERIQUE),
            ("nb_releves_a_surveiller", _TYPE_NUMERIQUE),
            ("taux_releves_a_risque_pct", _TYPE_NUMERIQUE),
            ("nb_pannes_historiques", _TYPE_NUMERIQUE),
            ("temperature_air_moyenne_k", _TYPE_NUMERIQUE),
            ("puissance_moyenne_w", _TYPE_NUMERIQUE),
            ("couple_moyen_nm", _TYPE_NUMERIQUE),
            ("usure_moyenne_min", _TYPE_NUMERIQUE),
        ),
        "tri_defaut": ("date_jour", "desc"),
        "filtres": {
            "date_debut": {"colonne": "date_jour", "operateur": "date_min", "type": "date", "libelle": "Du"},
            "date_fin": {"colonne": "date_jour", "operateur": "date_max", "type": "date", "libelle": "Au"},
        },
    },
    "gold_alertes": {
        "libelle": "Alertes machines",
        "table": "gold_alertes",
        "colonnes": _colonnes(
            ("alerte_id", _TYPE_IDENTIFIANT),
            ("machine_id", _TYPE_IDENTIFIANT),
            ("nom_machine", _TYPE_TEXTE),
            ("date_mesure", _TYPE_DATE),
            ("type_produit", _TYPE_TEXTE),
            ("nombre_risques", _TYPE_NUMERIQUE),
            ("motifs_risque", _TYPE_TEXTE),
            ("statut_sante", _TYPE_TEXTE),
            ("etat_alerte", _TYPE_TEXTE),
            ("date_creation_alerte", _TYPE_DATE),
        ),
        "tri_defaut": ("date_creation_alerte", "desc"),
        "filtres": {
            "statut": {"colonne": "etat_alerte", "operateur": "eq", "type": "texte", "libelle": "Statut"},
            "machine": {"colonne": "machine_id", "operateur": "eq", "type": "texte", "libelle": "Machine"},
        },
    },
    "gold_qualite": {
        "libelle": "Qualité des données",
        "table": "gold_qualite",
        "colonnes": _colonnes(
            ("run_id", _TYPE_IDENTIFIANT),
            ("date_execution", _TYPE_DATE),
            ("nb_fichiers_analyses", _TYPE_NUMERIQUE),
            ("nb_fichiers_valides", _TYPE_NUMERIQUE),
            ("nb_fichiers_invalides", _TYPE_NUMERIQUE),
            ("taux_conformite_fichiers_pct", _TYPE_NUMERIQUE),
            ("nb_releves_acceptes", _TYPE_NUMERIQUE),
            ("nb_doublons", _TYPE_NUMERIQUE),
            ("nb_fichiers_quarantaine", _TYPE_NUMERIQUE),
            ("nb_releves_inseres", _TYPE_NUMERIQUE),
            ("nb_releves_mis_a_jour", _TYPE_NUMERIQUE),
        ),
        "tri_defaut": ("date_execution", "desc"),
        "filtres": {
            "date_debut": {"colonne": "date_execution", "operateur": "date_min", "type": "date", "libelle": "Du"},
            "date_fin": {"colonne": "date_execution", "operateur": "date_max", "type": "date", "libelle": "Au"},
        },
    },
    "registre_fichiers_charges": {
        "libelle": "Fichiers chargés",
        "table": "registre_fichiers_charges",
        "colonnes": _colonnes(
            ("id_registre", _TYPE_NUMERIQUE),
            ("nom_fichier", _TYPE_TEXTE),
            ("flux_id", _TYPE_TEXTE),
            ("source_donnee", _TYPE_TEXTE),
            ("sha256_fichier", _TYPE_IDENTIFIANT),
            ("nb_releves", _TYPE_NUMERIQUE),
            ("statut_chargement", _TYPE_TEXTE),
            ("date_chargement", _TYPE_DATE),
            ("dernier_run_id", _TYPE_IDENTIFIANT),
        ),
        "tri_defaut": ("date_chargement", "desc"),
        "filtres": {
            "statut": {"colonne": "statut_chargement", "operateur": "eq", "type": "texte", "libelle": "Statut"},
            "recherche": {"colonne": "nom_fichier", "operateur": "like", "type": "texte", "libelle": "Recherche"},
        },
    },
}

CLE_QUARANTAINE = "quarantaine"

_COLONNES_QUARANTAINE = _colonnes(
    ("nom_fichier", _TYPE_TEXTE),
    ("categorie", _TYPE_TEXTE),
    ("source", _TYPE_TEXTE),
    ("sha256", _TYPE_IDENTIFIANT),
    ("date_validation", _TYPE_DATE),
    ("cause", _TYPE_TEXTE),
)

_MOTIF_DATE_VALIDATION = re.compile(r"^Date de validation\s*:\s*(\S+)", re.MULTILINE)
_MOTIF_SECTION_MOTIFS = re.compile(
    r"--- Motifs précis du rejet ---\s*\n(?P<motifs>.*?)(?:\n---|\Z)",
    re.DOTALL,
)
_LONGUEUR_MAX_CAUSE = 2000


def ouvrir_connexion_lecture(chemin_bd: Path | str) -> sqlite3.Connection:
    """Ouvre une connexion SQLite strictement en lecture seule (``mode=ro``)."""
    chemin = Path(chemin_bd).absolute().as_posix()
    uri = "file:" + quote(chemin, safe="/:") + "?mode=ro"
    connexion = sqlite3.connect(uri, uri=True, timeout=30)
    connexion.row_factory = sqlite3.Row
    return connexion


def jeux_disponibles() -> list[dict]:
    """Retourne la liste ordonnée des jeux consultables avec leurs métadonnées."""
    jeux = []
    for cle, definition in JEUX_SQL.items():
        jeux.append({
            "cle": cle,
            "libelle": definition["libelle"],
            "colonnes": definition["colonnes"],
            "filtres": _metadonnees_filtres(definition["filtres"]),
        })
    jeux.insert(5, {
        "cle": CLE_QUARANTAINE,
        "libelle": "Quarantaine",
        "colonnes": _COLONNES_QUARANTAINE,
        "filtres": _metadonnees_filtres({
            "categorie": {"type": "texte", "libelle": "Catégorie"},
            "date_debut": {"type": "date", "libelle": "Du"},
            "date_fin": {"type": "date", "libelle": "Au"},
        }),
    })
    return jeux


def _metadonnees_filtres(filtres: dict) -> list[dict]:
    return [
        {"cle": cle, "type": definition["type"], "libelle": definition["libelle"]}
        for cle, definition in filtres.items()
    ]


def valider_pagination(parametres) -> tuple[int, int]:
    """Borne la pagination : page entière ≥ 1, taille entière entre 1 et 200."""
    try:
        page = int(parametres.get("page", "1"))
        taille = int(parametres.get("taille", str(TAILLE_PAGE_DEFAUT)))
    except (TypeError, ValueError):
        raise ValueError("pagination invalide") from None
    return max(1, page), min(TAILLE_PAGE_MAX, max(1, taille))


def valider_tri(definition: dict, tri: str | None, sens: str | None) -> tuple[str, str]:
    """N'accepte qu'une colonne de la liste blanche et un sens ``asc``/``desc``."""
    tri_defaut, sens_defaut = definition["tri_defaut"]
    colonnes_autorisees = {c["nom"] for c in definition["colonnes"]}
    tri = tri or tri_defaut
    sens = (sens or sens_defaut).lower()
    if tri not in colonnes_autorisees:
        raise ValueError("tri hors liste blanche")
    if sens not in SENS_AUTORISES:
        raise ValueError("sens de tri invalide")
    return tri, sens


def _construire_where(definition: dict, parametres) -> tuple[str, list]:
    """Construit la clause WHERE paramétrée ; refuse tout filtre hors liste blanche."""
    clauses = []
    valeurs = []
    cles_speciales = {"page", "taille", "tri", "sens"}
    for cle, valeur_brute in parametres.items():
        if cle in cles_speciales:
            continue
        valeur = (valeur_brute or "").strip()
        if not valeur:
            continue
        filtre = definition["filtres"].get(cle)
        if filtre is None:
            raise ValueError("filtre hors liste blanche")
        colonne = filtre["colonne"]
        operateur = filtre["operateur"]
        if operateur == "eq":
            clauses.append(f"{colonne} = ?")
            valeurs.append(valeur)
        elif operateur == "like":
            clauses.append(f"{colonne} LIKE ?")
            valeurs.append(f"%{valeur}%")
        elif operateur == "recherche_id":
            clauses.append(f"({colonne} LIKE ? OR CAST(udi AS TEXT) = ?)")
            valeurs.extend([f"%{valeur}%", valeur])
        elif operateur == "date_min":
            clauses.append(f"date({colonne}) >= date(?)")
            valeurs.append(valeur)
        elif operateur == "date_max":
            clauses.append(f"date({colonne}) <= date(?)")
            valeurs.append(valeur)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    return where, valeurs


def consulter_jeu_sql(
    cle: str,
    chemin_bd: Path | str,
    parametres,
) -> dict:
    """Exécute une consultation paginée en lecture seule sur un jeu SQL."""
    definition = JEUX_SQL.get(cle)
    if definition is None:
        raise KeyError(cle)

    page, taille = valider_pagination(parametres)
    tri, sens = valider_tri(definition, parametres.get("tri"), parametres.get("sens"))
    where, valeurs = _construire_where(definition, parametres)

    colonnes = [c["nom"] for c in definition["colonnes"]]
    selection = ", ".join(colonnes)
    table = definition["table"]

    connexion = ouvrir_connexion_lecture(chemin_bd)
    try:
        total = int(
            connexion.execute(f"SELECT COUNT(*) FROM {table}{where}", valeurs).fetchone()[0]
        )
        lignes = connexion.execute(
            f"SELECT {selection} FROM {table}{where} ORDER BY {tri} {sens.upper()} LIMIT ? OFFSET ?",
            [*valeurs, taille, (page - 1) * taille],
        ).fetchall()
    finally:
        connexion.close()

    return {
        "jeu": cle,
        "libelle": definition["libelle"],
        "colonnes": definition["colonnes"],
        "lignes": [dict(ligne) for ligne in lignes],
        "total": total,
        "page": page,
        "taille": taille,
        "pages": max(1, (total + taille - 1) // taille),
        "tri": tri,
        "sens": sens,
    }


def _lire_details_quarantaine(rapport: Path) -> dict:
    """Extrait la date de validation et la cause d'un rapport ``.erreurs.txt``."""
    try:
        texte = Path(rapport).read_text(encoding="utf-8")
    except OSError:
        return {"date_validation": None, "cause": ""}
    date_validation = None
    if (m := _MOTIF_DATE_VALIDATION.search(texte)) is not None:
        date_validation = m.group(1)
    cause = ""
    if (m := _MOTIF_SECTION_MOTIFS.search(texte)) is not None:
        cause = m.group("motifs").strip()
    if not cause:
        lignes = [ligne.strip() for ligne in texte.splitlines() if ligne.strip().startswith("- ")]
        cause = "\n".join(lignes)
    return {"date_validation": date_validation, "cause": cause[:_LONGUEUR_MAX_CAUSE]}


def consulter_quarantaine(dossier_quarantaine: Path | str, parametres) -> dict:
    """Consultation paginée des fichiers de quarantaine lus depuis le système de fichiers."""
    page, taille = valider_pagination(parametres)

    enregistrements = []
    for fichier in lister_quarantaine(Path(dossier_quarantaine)):
        details = _lire_details_quarantaine(fichier["rapport"])
        enregistrements.append({
            "nom_fichier": fichier["nom_fichier"],
            "categorie": fichier.get("categorie"),
            "source": fichier.get("source"),
            "sha256": fichier.get("sha256"),
            "date_validation": details["date_validation"],
            "cause": details["cause"],
        })

    cles_speciales = {"page", "taille", "tri", "sens"}
    filtres_connus = {"categorie", "date_debut", "date_fin"}
    for cle, valeur_brute in parametres.items():
        if cle in cles_speciales:
            continue
        valeur = (valeur_brute or "").strip()
        if not valeur:
            continue
        if cle not in filtres_connus:
            raise ValueError("filtre hors liste blanche")
        if cle == "categorie":
            enregistrements = [e for e in enregistrements if e["categorie"] == valeur]
        elif cle == "date_debut":
            enregistrements = [
                e for e in enregistrements
                if e["date_validation"] and e["date_validation"][:10] >= valeur
            ]
        elif cle == "date_fin":
            enregistrements = [
                e for e in enregistrements
                if e["date_validation"] and e["date_validation"][:10] <= valeur
            ]

    definition_tri = {"colonnes": _COLONNES_QUARANTAINE, "tri_defaut": ("date_validation", "desc")}
    tri, sens = valider_tri(definition_tri, parametres.get("tri"), parametres.get("sens"))
    enregistrements.sort(
        key=lambda e: (e.get(tri) is None, str(e.get(tri) or "")),
        reverse=(sens == "desc"),
    )

    total = len(enregistrements)
    debut = (page - 1) * taille
    return {
        "jeu": CLE_QUARANTAINE,
        "libelle": "Quarantaine",
        "colonnes": _COLONNES_QUARANTAINE,
        "lignes": enregistrements[debut:debut + taille],
        "total": total,
        "page": page,
        "taille": taille,
        "pages": max(1, (total + taille - 1) // taille),
        "tri": tri,
        "sens": sens,
    }
