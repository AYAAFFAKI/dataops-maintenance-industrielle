# Maintenance Prédictive – Pipeline DataOps

Application universitaire **locale** de maintenance prédictive industrielle, construite autour d'un pipeline batch :

```text
data/source (CSV, TXT, JSON + référentiel machines SQL)
  -> Landing -> Bronze -> Validation -> Silver -> Gold -> Alertes
  -> Notifications internes -> Audit
```

Le projet est une application **Flask + SQLite** lançable avec `python -m app`. Les anciens composants d'orchestration et de supervision externes ont été supprimés du périmètre. Elle comprend le pipeline batch en cinq modes, les notifications internes, une connexion simple, la consultation en lecture seule des données et un dashboard Chart.js.

## Interface

Une fois connecté, le menu latéral donne accès à cinq pages :

- **Lancer** : les cinq modes d'exécution (exécution complète, recalcul du Gold sur une période, jours manquants, retraitement d'une catégorie ou d'un fichier de la quarantaine). Les cartes d'étapes sont suivies en direct pendant le run, avec une carte Quarantaine si des fichiers sont rejetés.
- **Exécutions** : tableau des runs avec statut, durée et SLA ; détail des étapes et logs au clic.
- **Données** : consultation **en lecture seule** des jeux de données (relevés Silver, machines, statistiques journalières, alertes, qualité, quarantaine avec la cause du rejet lue dans les `.erreurs.txt`, registre des fichiers chargés). Pagination côté serveur (50 lignes par défaut, 200 maximum), tri par colonne et filtres, le tout borné par des listes blanches écrites dans `app/donnees.py` ; la connexion SQLite est ouverte avec `mode=ro`.
- **Notifications** : cartes triées par date, badge de non lues dans le menu, marquage comme lu.
- **Dashboard** : six graphiques Chart.js (fichier local `static/vendor/chart.min.js`) avec infobulles au survol, alimentés par `/api/dashboard`.

Toutes les pages et routes JSON exigent la connexion ; les réponses `/api/*` portent `Cache-Control: no-store` pour que le suivi en direct ne réutilise jamais une réponse périmée.

## Installation dans l'environnement Conda

Depuis la racine du projet :

```bash
conda env create -f environment.yml
conda activate maintenance-dataops
pytest
```

Pour mettre à jour l'environnement après modification de `requirements.txt` :

```bash
conda env update -f environment.yml --prune
```

Après avoir configuré `.env` comme indiqué plus bas, créer le premier utilisateur puis lancer l'application :

```bash
python creer_utilisateur.py --role admin
python -m app
```

Le mot de passe est demandé interactivement, masqué puis confirmé ; il n'est jamais accepté en argument. Le rôle (`admin` ou `lecteur`) est encore enregistré en base mais ne restreint rien : il n'y a qu'un seul niveau d'accès.

## Données fournies et régénération

La base `data/db/projet.db` est conservée et contient déjà les données métier historiques. Ne la supprimez pas.

Les fichiers batch valides actuels couvrent les UDI 1 à 8000 :

- `data/source/releves.csv` : UDI 1 à 4000, séparateur `,` ;
- `data/source/releves.txt` : UDI 4001 à 6000, séparateur `|` ;
- `data/source/releves.json` : UDI 6001 à 8000, liste d'objets JSON ;
- `data/source/referentiel_machines.db` : référentiel simulé de 20 machines.

Les UDI 8001 à 10000 présents dans la base historique provenaient d'une source HTTP externe supprimée du projet. Ils sont conservés comme données historiques, mais ne sont plus réingérés. En cas de régénération complète des fichiers sources, le périmètre batch reconstruit est donc de 8 000 relevés.

Si les fichiers de données sont absents, les scripts existants peuvent les régénérer sans inventer de nouvelles mesures :

```bash
python scripts/generation_sources.py
python scripts/generation_fichiers_invalides.py
python scripts/generation_referentiel_machines.py
```

`generation_sources.py` régénère `data/staging/ai4i2020_enrichi.csv` à partir de `data/source/ai4i2020.csv` si nécessaire. Les fichiers invalides servent uniquement à démontrer la validation et la quarantaine.

## Architecture et structure de travail

```text
app/
  __init__.py        fabrique Flask et configuration (SECRET_KEY, session, racine)
  __main__.py        lancement : python -m app
  config.py          retries, délais, timeouts, SLA, expiration de session
  database.py        connexions SQLite, PRAGMA, transactions, migrations
  executeur.py       orchestrateur maison : retry, timeout coopératif, états
  notifications.py   notifications internes dédupliquées
  auth.py            connexion simple : hachage, session, audit
  routes.py          pages HTML et API JSON internes
  donnees.py         consultation en lecture seule, listes blanches des jeux
  dashboard.py       requêtes SQL des six indicateurs du dashboard
  templates/         base, connexion, lancer, executions, donnees, notifications, dashboard
  static/css/        style.css (thème industrie / capteurs)
  static/js/         commun, lancer, executions, donnees, notifications, dashboard
  static/vendor/     chart.min.js (Chart.js local, aucun CDN)
pipelines/principal.py  pipeline unique en cinq modes et validation serveur
scripts/             ingestion, validation, transformation, Gold et backfill réutilisés
config/              contrat de données et règles métier
data/source/         fichiers sources batch et référentiel SQL
data/landing/        zone de réception intermédiaire
data/bronze/         archives brutes avec métadonnées SHA-256
data/quarantine/     fichiers rejetés et rapports d'erreurs .erreurs.txt
data/db/projet.db    base SQLite unique
tests/               tests pytest
creer_utilisateur.py création interactive d'un utilisateur
environment.yml      environnement Conda (référence requirements.txt)
```

L'architecture sépare trois couches : la logique métier batch (`scripts/`, `pipelines/`), l'orchestration technique (`app/executeur.py`) et la présentation (`app/routes.py`, gabarits et fichiers statiques). L'accès SQLite est centralisé dans `app/database.py` ; les requêtes sont paramétrées, les noms de tables et colonnes exposés à l'interface proviennent de listes blanches.

## Configuration locale

Copier `.env.example` en `.env` et remplacer `SECRET_KEY` par une valeur longue et aléatoire :

```bash
python -c "import secrets; print(secrets.token_hex(32))"
```

Le fichier `.env` réel ne doit jamais être livré. `python -m app` refuse de démarrer si `SECRET_KEY` est absente, inchangée ou trop courte.

## Sécurité applicative : périmètre volontairement limité

L'application ne comporte qu'une **connexion simple**. La sécurité avancée — protection CSRF, limitation des tentatives de connexion, en-têtes de sécurité (CSP et apparentés) — est **volontairement hors périmètre** : elle est prise en charge par d'autres personnes. Il n'y a qu'un seul niveau d'accès : tout utilisateur connecté peut lancer un run et consulter toutes les pages (la colonne `role` existe encore en base mais ne bloque rien).

Ce qui est en place :

- toutes les pages et API JSON métier exigent une session authentifiée ;
- les mots de passe sont hachés avec Werkzeug ; aucun compte ni mot de passe par défaut n'est créé ;
- la session est un cookie signé par `SECRET_KEY`, `HttpOnly`, `SameSite=Lax`, avec expiration après 30 minutes d'inactivité (expiration glissante) ;
- les connexions, déconnexions et demandes de lancement sont auditées dans `journal_actions`, sans jamais enregistrer de mot de passe ;
- les réponses `/api/*` portent `Cache-Control: no-store` pour que le suivi en direct ne réutilise jamais une ancienne réponse ;
- les gabarits n'utilisent ni JavaScript ni CSS en ligne, par lisibilité.

## Orchestrateur maison et timeout coopératif

Le pipeline est exécuté par `app/executeur.py`, en Python pur, séquentiellement et dans un thread d'arrière-plan unique. Un verrou applicatif refuse proprement tout second lancement pendant qu'un run est actif.

Le timeout est **coopératif** : la fonction métier d'une étape appelle `contexte.verifier_timeout()` entre deux fichiers, entre deux lots ou après une opération critique. Cette approche est différente d'un arrêt forcé :

- le moteur ne tue jamais un thread Python, ce qui serait imprévisible et non portable ;
- une transaction SQLite n'est jamais interrompue brutalement au milieu d'une écriture ;
- si l'échéance est dépassée pendant une opération critique, l'opération se termine ou fait rollback avant que l'étape soit déclarée en échec ;
- l'étape ne doit pas démarrer un nouveau fichier ou un nouveau lot après l'échéance.

En contrepartie, un traitement qui n'appellerait jamais `verifier_timeout()` ne pourrait pas être interrompu immédiatement. Les étapes du pipeline doivent donc respecter ce contrat ; les tests vérifient qu'aucune écriture tardive n'est produite par une étape coopérative déclarée en échec.

Les nouvelles tentatives utilisent un backoff exponentiel : première attente `delai_initial`, puis doublement à chaque tentative supplémentaire. Les états persistés sont `en_attente`, `en_cours`, `reussie`, `echouee`, `reessai`, `ignoree` et `quarantaine`.

## Chart.js

Le dashboard charge `app/static/vendor/chart.min.js` (Chart.js v4.4.7), servi localement : aucun CDN n'est sollicité à l'exécution. Si ce fichier venait à manquer, placez la bibliothèque réelle à cet emplacement ; ne le remplacez pas par un fichier simulé. À noter : le fichier était absent de l'archive d'origine et a été placé dans l'arborescence pendant le développement, en dehors de l'outillage du projet.

## Tests

```bash
pytest
```

Les tests utilisent des bases SQLite temporaires et ne modifient jamais `data/db/projet.db`.
