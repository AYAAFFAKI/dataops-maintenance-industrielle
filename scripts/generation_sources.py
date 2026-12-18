"""Génération reproductible des sources batch CSV, TXT et JSON.

Le dataset enrichi ``data/staging/ai4i2020_enrichi.csv`` est réparti sans
modification métier selon les plages historiques du projet :

- UDI 1 à 4000    -> ``data/source/releves.csv`` ;
- UDI 4001 à 6000 -> ``data/source/releves.txt`` ;
- UDI 6001 à 8000 -> ``data/source/releves.json``.

Les UDI 8001 à 10000 étaient réservés dans le projet initial à une ingestion
HTTP externe supprimée du périmètre. Ils ne sont ni modifiés ni répartis dans
une autre source afin de ne pas inventer une nouvelle provenance. Une régénération
complète reconstruit donc 8 000 relevés batch ; la base ``projet.db`` fournie
conserve les données historiques déjà chargées.
"""

import subprocess
import sys
from pathlib import Path

import pandas as pd

RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_PREPARATION = RACINE_PROJET / "scripts" / "preparation_donnees.py"
CHEMIN_ENRICHI = RACINE_PROJET / "data" / "staging" / "ai4i2020_enrichi.csv"
CHEMIN_SOURCE_CSV = RACINE_PROJET / "data" / "source" / "releves.csv"
CHEMIN_SOURCE_TXT = RACINE_PROJET / "data" / "source" / "releves.txt"
CHEMIN_SOURCE_JSON = RACINE_PROJET / "data" / "source" / "releves.json"

COLONNES_ENTIERES = (
    "UDI",
    "Rotational speed [rpm]",
    "Tool wear [min]",
    "Machine failure",
    "TWF",
    "HDF",
    "PWF",
    "OSF",
    "RNF",
)
COLONNES_FLOTTANTES = ("Air temperature [K]", "Process temperature [K]", "Torque [Nm]")
COLONNES_TEXTE = ("Product ID", "Type", "machine_id", "date_mesure")


def charger_dataset_enrichi() -> pd.DataFrame:
    """Charge le dataset enrichi et le régénère uniquement s'il est absent."""
    if not CHEMIN_ENRICHI.exists():
        subprocess.run([sys.executable, str(CHEMIN_PREPARATION)], check=True)
    df = pd.read_csv(CHEMIN_ENRICHI, encoding="utf-8")
    if df.shape != (10000, 16):
        raise ValueError(f"Dimensions inattendues du dataset enrichi : {df.shape}")
    if not df["UDI"].is_unique:
        raise ValueError("La colonne UDI n'est pas unique dans le dataset enrichi")
    if int(df.isna().sum().sum()) != 0:
        raise ValueError("Des valeurs manquantes sont présentes dans le dataset enrichi")
    return df.sort_values("UDI").reset_index(drop=True)


def repartir_sources_batch(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Répartit les relevés batch selon les plages d'UDI historiques."""
    return {
        "csv": df[(df["UDI"] >= 1) & (df["UDI"] <= 4000)].copy(),
        "txt": df[(df["UDI"] >= 4001) & (df["UDI"] <= 6000)].copy(),
        "json": df[(df["UDI"] >= 6001) & (df["UDI"] <= 8000)].copy(),
    }


def ecrire_sources(sources: dict[str, pd.DataFrame]) -> dict[str, Path]:
    """Écrit les trois fichiers sources batch et retourne leurs chemins."""
    CHEMIN_SOURCE_CSV.parent.mkdir(parents=True, exist_ok=True)
    sources["csv"].to_csv(CHEMIN_SOURCE_CSV, sep=",", index=False, encoding="utf-8")
    sources["txt"].to_csv(CHEMIN_SOURCE_TXT, sep="|", index=False, encoding="utf-8")
    sources["json"].to_json(
        CHEMIN_SOURCE_JSON,
        orient="records",
        indent=2,
        force_ascii=False,
    )
    return {"csv": CHEMIN_SOURCE_CSV, "txt": CHEMIN_SOURCE_TXT, "json": CHEMIN_SOURCE_JSON}


def relire_sources(chemins: dict[str, Path]) -> dict[str, pd.DataFrame]:
    """Relit les fichiers écrits avec le séparateur propre à chaque format."""
    return {
        "csv": pd.read_csv(chemins["csv"], sep=",", encoding="utf-8"),
        "txt": pd.read_csv(chemins["txt"], sep="|", encoding="utf-8"),
        "json": pd.read_json(chemins["json"], orient="records", encoding="utf-8", convert_dates=False),
    }


def verifier_sources(sources_relues: dict[str, pd.DataFrame], reference: pd.DataFrame) -> dict:
    """Contrôle les dimensions, l'unicité des UDI et l'équivalence métier."""
    attendus = {"csv": (4000, 1, 4000), "txt": (2000, 4001, 6000), "json": (2000, 6001, 8000)}
    ensembles = []
    colonnes_reference = list(reference.columns)

    for nom, (nb_attendu, udi_min, udi_max) in attendus.items():
        df = sources_relues[nom]
        if len(df) != nb_attendu:
            raise ValueError(f"{nom} : {len(df)} relevés au lieu de {nb_attendu}")
        if list(df.columns) != colonnes_reference:
            raise ValueError(f"{nom} : colonnes différentes du dataset enrichi")
        if int(df.isna().sum().sum()) != 0:
            raise ValueError(f"{nom} : valeurs manquantes détectées")
        if not df["UDI"].is_unique or int(df["UDI"].min()) != udi_min or int(df["UDI"].max()) != udi_max:
            raise ValueError(f"{nom} : unicité ou plage d'UDI incorrecte")
        if int(df["machine_id"].nunique()) != 20:
            raise ValueError(f"{nom} : 20 machines attendues")
        pd.to_datetime(df["date_mesure"], format="%Y-%m-%d %H:%M:%S", errors="raise")
        ensembles.append(set(df["UDI"]))

    udis = set().union(*ensembles)
    if len(udis) != 8000 or sum(len(s) for s in ensembles) != 8000:
        raise ValueError("Chevauchement ou perte d'UDI dans les sources batch")

    reconstitue = pd.concat(sources_relues.values(), ignore_index=True).sort_values("UDI").reset_index(drop=True)
    reference_batch = reference[reference["UDI"] <= 8000].reset_index(drop=True)
    for col in COLONNES_TEXTE:
        if not (reconstitue[col].astype(str) == reference_batch[col].astype(str)).all():
            raise ValueError(f"Différence détectée sur la colonne texte '{col}'")
    for col in COLONNES_ENTIERES:
        if not (reconstitue[col].astype("int64") == reference_batch[col].astype("int64")).all():
            raise ValueError(f"Différence détectée sur la colonne entière '{col}'")
    for col in COLONNES_FLOTTANTES:
        ecart = float((reconstitue[col].astype(float) - reference_batch[col].astype(float)).abs().max())
        if ecart >= 1e-9:
            raise ValueError(f"Écart numérique trop élevé sur '{col}' : {ecart}")

    return {
        "nb_releves": 8000,
        "udi_min": 1,
        "udi_max": 8000,
        "par_source": {nom: len(df) for nom, df in sources_relues.items()},
    }


def generer_sources_batch() -> dict:
    """Génère puis vérifie les trois fichiers batch de ``data/source``."""
    reference = charger_dataset_enrichi()
    chemins = ecrire_sources(repartir_sources_batch(reference))
    verification = verifier_sources(relire_sources(chemins), reference)
    return {"chemins": {k: str(v) for k, v in chemins.items()}, **verification}


if __name__ == "__main__":
    bilan = generer_sources_batch()
    print("Sources batch générées et vérifiées :")
    print(f"- total : {bilan['nb_releves']} relevés (UDI {bilan['udi_min']} à {bilan['udi_max']})")
    for nom, nb in bilan["par_source"].items():
        print(f"- {nom} : {nb} relevés -> {bilan['chemins'][nom]}")
    print("Note : les UDI 8001 à 10000 restent hors batch car leur ingestion HTTP initiale a été supprimée.")
