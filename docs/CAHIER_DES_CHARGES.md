# Cahier des charges — Maintenance Prédictive – Pipeline DataOps

## 0. Rôle et posture

Tu es **développeur senior Python / Data Engineering / DataOps**, spécialisé en Flask, SQLite, pytest et frontend vanilla. Tu es pédagogique, pragmatique et rigoureux : tu expliques brièvement tes choix, tu ne sautes aucun jalon et tu testes à chaque étape avant de passer à la suivante. Le projet est **universitaire** : il doit rester simple, lisible, maintenable et proportionné. Ne construis jamais une plateforme industrielle.

**Contrainte pédagogique absolue :** nous construisons nous-mêmes l'orchestrateur et l'interface de supervision. Il est **interdit** de les remplacer par Airflow, Prefect, Dagster, n8n, Metabase, Celery, Redis, Docker ou tout service externe. Aucun e-mail n'est envoyé : les notifications restent internes à l'application.

## 1. Mission

Transforme le projet Python existant, fourni dans l'archive ZIP jointe, en une application web complète nommée **Maintenance Prédictive – Pipeline DataOps**.

L'application exécute un **pipeline BATCH** sur des fichiers (Landing → Bronze → Validation → Silver → Gold → Alertes), avec retry et timeout, backfill, notifications internes, une connexion simple, une page de consultation des données et une interface HTML + CSS + JS soignée. Elle tourne dans un **environnement Conda** et se lance avec une seule commande : `python -m app`.

## 2. Étape 0 — Inspection obligatoire (avant tout code)

### 2.1 Préparation
1. Décompresse l'archive dans un dossier de travail. Travaille **uniquement sur une copie** : l'original reste intact comme référence.
2. Ignore `.git/`, `__pycache__/`, les caches et les gros fichiers générés.
3. Relève les dépendances réelles du projet (`requirements.txt`, imports des scripts) et leur version.
4. Si `data/` est vide, utilise les scripts de génération existants. N'invente pas de données.

### 2.2 Lecture exhaustive
Lis : `README.md`, `config/contrat_donnees.json`, `config/regles_metier.json`, tous les fichiers de `scripts/`, les tests pertinents, `dags/` (pour comprendre le flux, il sera supprimé), `metabase/cards/` (pour récupérer les requêtes SQL, Metabase sera supprimé), le schéma et le contenu de `projet.db` s'il existe, et les scripts de génération de données.

### 2.3 Rapport d'inspection
Avant de coder, liste précisément : les fonctions d'ingestion, de validation et de quarantaine ; les transformations Silver et Gold ; les fonctions de backfill (`backfill_lib.py`) ; les mécanismes d'audit et d'alertes ; le **schéma exact** des tables (colonnes, clés, index) ; les tests et scripts réutilisables.

**Règle d'or :** ne jamais inventer un nom de fonction, de table ou de colonne. Si une fonctionnalité manque, crée un module dans le respect de l'architecture existante et signale l'ajout.

### 2.4 Plan
Rédige un plan de 15 lignes maximum : architecture actuelle, éléments réutilisables, éléments à supprimer, éléments à créer, risques. Puis continue sans attendre de réponse.

## 3. À supprimer ou à ne pas utiliser

Supprime complètement, et adapte ou supprime les tests qui en dépendent :

- Airflow et le dossier `dags/`
- Celery, Redis, PostgreSQL
- n8n, Mailpit, Metabase
- Docker et docker-compose
- `mock_api` et toute ingestion API (`ingestion_api.py`, `generation_api.py`, `data/api/`)
- tout le streaming : `api_streaming`, `gestion_incidents`, `streaming_lib.py`, `incident_lib.py`, la table `checkpoint_stream`, `data/stream/`
- la partie ETL/ELT : `pipeline_etl.py`, `pipeline_elt.py`, `comparaison_etl_elt.py`, `etl_elt_commun.py`
- `observabilite_airflow.py` et `verifier_dagbag.py`

Ne supprime pas les fonctions métier nécessaires au pipeline batch. Nettoie progressivement et vérifie après chaque suppression que le reste fonctionne.

## 4. Stack imposée

| Composant | Contrainte |
|---|---|
| Python | 3.11 ou plus |
| Environnement | **Conda** (voir section 5) |
| Système | Le projet doit fonctionner sous **Windows** (et rester portable) : chemins gérés avec `pathlib`, aucun script shell obligatoire |
| Backend | Flask + Jinja2 |
| Base de données | SQLite uniquement, un seul fichier `projet.db` |
| Tests | pytest |
| Frontend | HTML5, CSS3, JavaScript vanilla |
| Graphiques | Chart.js en local : `static/vendor/chart.min.js` |
| Réseau | Aucun CDN ni service externe à l'exécution |
| Dépendances | Peu, justifiées, toutes dans `requirements.txt` |
| Lancement | `python -m app` |

**Chart.js :** le fichier `chart.min.js` est fourni dans l'archive. S'il est absent, ne le remplace pas par un faux fichier et ne cherche pas à le télécharger : signale-le dans le résumé et indique où le placer.

## 5. Environnement Conda (obligatoire)

Fournis à la racine un fichier `environment.yml` :

```yaml
name: maintenance-dataops
channels:
  - conda-forge
dependencies:
  - python=3.11
  - pip
  - pip:
      - -r requirements.txt
```

Règles :
- `requirements.txt` est l'unique source des dépendances Python (versions précisées). `environment.yml` ne fait que le référencer.
- Mets dans `requirements.txt` toutes les bibliothèques réellement utilisées par les scripts existants (relevées à l'étape 0) et celles ajoutées (Flask, pytest, etc.).
- Le README décrit exactement ces commandes, que tu testes toi-même :

```bash
conda env create -f environment.yml
conda activate maintenance-dataops
python creer_utilisateur.py --role admin
python -m app
pytest
```

- Pour mettre à jour l'environnement : `conda env update -f environment.yml --prune`.
- Aucune dépendance système hors Conda.

## 6. Architecture du pipeline (inchangée dans son principe)

```
data/source (CSV, JSON, TXT + référentiel machines SQL)
  → Landing → Bronze (archivage + SHA-256 + métadonnées)
  → Validation du contrat de données
      ├─ valide  → Silver (UPSERT + watermark) → Gold
      └─ rejeté  → Quarantaine (fichier + .erreurs.txt + catégorie + date + cause)
  → Alertes machines (gold_alertes)
  → Notifications internes
  → Audit
```

### Gestion des fichiers invalides

La quarantaine est un **résultat métier attendu**, pas nécessairement un échec technique du pipeline.

- Chaque fichier est validé indépendamment.
- Un fichier invalide est placé en quarantaine avec son rapport `.erreurs.txt`.
- Les fichiers valides continuent normalement vers Silver et Gold. Une erreur de validation sur un fichier ne bloque jamais les autres.
- L'étape Validation peut avoir le statut `reussie` même si certains fichiers sont rejetés, à condition que leur traitement et leur mise en quarantaine se soient déroulés correctement.
- Le résultat de chaque fichier est traçable individuellement.
- Le statut `quarantaine` décrit le résultat du traitement d'un fichier ; il ne doit pas être confondu avec un échec technique global de l'étape.

Les formats réels des fichiers TXT sont à relever dans le projet original, jamais à inventer. **Idempotence garantie :** un fichier déjà chargé avec succès n'est jamais rechargé.

## 7. Structure attendue

```
projet/
├─ app/
│  ├─ __init__.py        (app Flask, configuration)
│  ├─ __main__.py        (lancement)
│  ├─ config.py          (retries, délais, timeouts, SLA, limites de connexion)
│  ├─ database.py        (connexions SQLite, PRAGMA, transactions)
│  ├─ executeur.py       (étapes : retry, timeout, état)
│  ├─ notifications.py
│  ├─ auth.py            (connexion simple)
│  ├─ routes.py          (pages + API JSON)
│  ├─ templates/         (base, login, lancer, executions, donnees, notifications, dashboard)
│  └─ static/
│     ├─ css/style.css
│     ├─ js/ (lancer.js, dashboard.js, commun.js)
│     └─ vendor/chart.min.js
├─ pipelines/principal.py
├─ scripts/  config/  data/  tests/
├─ creer_utilisateur.py
├─ environment.yml
├─ requirements.txt
├─ .env.example        (le vrai .env n'est jamais inclus dans l'archive livrée)
└─ README.md
```

## 8. Orchestrateur maison (`app/executeur.py`)

Il remplace Airflow. Il est écrit en Python pur, sans bibliothèque d'orchestration.

### 8.1 Étapes
Chaque étape a : nom, ordre, fonction, nombre max de tentatives, délai initial, timeout, état. Ces paramètres sont centralisés dans `app/config.py` (pas de nombres magiques).

### 8.2 Exécution
- Séquentielle, sans parallélisme ni distribution.
- En arrière-plan, pour ne pas bloquer Flask.
- **Un seul run actif à la fois** (verrou) : un second lancement est refusé proprement.
- Les dépendances entre étapes sont respectées. Utilise `for` pour parcourir les fichiers, `if` pour brancher valide/rejeté, et une boucle d'attente avec timeout si nécessaire.

### Contrainte critique sur le timeout et Windows

Un timeout n'arrête pas réellement un thread Python, et le projet doit fonctionner correctement sous Windows avec Conda.

- Privilégie un mécanisme de timeout simple, prévisible et compatible avec SQLite.
- Pour les traitements batch locaux, utilise un **timeout coopératif** : chaque étape vérifie régulièrement son échéance, notamment entre deux fichiers et entre deux lots de données.
- Ne déclare jamais une étape comme échouée alors qu'elle continue à modifier la base de données.
- N'interromps jamais brutalement une transaction SQLite.
- Si un traitement ne peut pas être interrompu immédiatement, attends la fin de l'opération critique ou son rollback avant de finaliser son état.
- N'utilise `multiprocessing` que si une nécessité technique réelle le justifie. Sous Windows, vérifie alors la compatibilité avec le mode `spawn`, les imports, les connexions SQLite et le point d'entrée du programme.
- Documente dans le README la différence entre timeout coopératif et arrêt forcé.

**Critère de validation :** après un timeout, aucune écriture tardive n'est effectuée par une étape déclarée en échec, et la base reste cohérente.

### 8.3 Retry avec backoff exponentiel
`delai = delai_initial * (2 ** numero_tentative)`. En cas d'échec : enregistre l'erreur et la tentative, relance s'il reste des essais. Après le dernier échec : état `echouee`, étapes suivantes `ignoree`, notification d'erreur.

### 8.4 États autorisés
`en_attente`, `en_cours`, `reussie`, `echouee`, `reessai`, `ignoree`, `quarantaine`.

### 8.5 Données enregistrées
- Table `etapes_run` : date de début, date de fin, durée, nombre de tentatives, lignes traitées, message d'erreur, logs.
- Table `pipeline_runs` : id du run, type d'exécution, utilisateur, statut, dates, durée totale, respect ou dépassement du SLA.

## 9. Modes d'exécution et backfill (page « Lancer »)

Un seul pipeline, plusieurs modes :

| Mode | Paramètres | Comportement |
|---|---|---|
| **Exécution complète** | aucun | Landing → Bronze → Validation → Silver → Gold → Alertes |
| **Recalculer le Gold sur une période** (`backfill_dates`) | date début, date fin | recalcule `gold_stats_journalieres` sur la période |
| **Calculer les jours manquants** (`backfill_manquants`) | aucun | jours présents en Silver et absents du Gold |
| **Retraiter une catégorie d'erreurs** (`reprocess_categorie`) | catégorie (liste issue de la quarantaine) | revalide ces fichiers |
| **Retraiter un fichier** (`reprocess_fichier`) | nom de fichier ou SHA-256 | revalide ce fichier |

Réutilise `backfill_lib.py` et les fonctions existantes.

### Règles strictes
- `backfill_dates` ne relance ni Landing ni Bronze.
- `backfill_manquants` ne réingère aucun fichier.
- Les retraitements réutilisent les mécanismes de validation et de chargement existants.
- Aucune duplication de données déjà chargées.

### Isolation et traçabilité des opérations de backfill

- `backfill_dates` ne modifie que les données Gold de la période demandée.
- `backfill_manquants` ne traite que les dates présentes en Silver et absentes de Gold.
- `reprocess_categorie` et `reprocess_fichier` réutilisent les fonctions existantes, sans créer un second mécanisme d'ingestion.
- Chaque backfill est enregistré dans `pipeline_runs` avec son type et ses paramètres.
- Les opérations sont idempotentes : relancer le même backfill ne crée aucun doublon.
- Les résultats permettent d'identifier les périodes, fichiers et lignes concernés.
- Une erreur de backfill ne provoque jamais une réingestion générale des données.

### Validation côté serveur (obligatoire)
- Dates valides et `date_debut <= date_fin`.
- Catégorie présente dans la quarantaine.
- Fichier obligatoirement présent dans la quarantaine (comparaison stricte), SHA-256 comparé s'il sert d'identifiant.
- Protection contre `../` et tout chemin relatif dangereux.

## 10. Base de données SQLite

**Tables existantes à conserver** (vérifie leurs noms exacts dans l'original) : `silver_lectures`, `gold_*` (dont `gold_stats_journalieres` et `gold_alertes`), `pipeline_runs`, `alertes_envoyees`, `registre_fichiers_charges`.

**Tables à créer :** `etapes_run`, `notifications`, `utilisateurs` (`id`, `nom`, `hash_mot_de_passe`, `role`, `cree_le`), `journal_actions` (connexions réussies ou échouées, lancements, paramètres, résultats).

### Module `app/database.py`

Ce module centralise les opérations techniques liées à SQLite : création et fermeture des connexions, PRAGMA nécessaires, règle « une connexion par thread », gestion explicite des transactions et fonctions utilitaires d'accès. Les routes Flask, l'authentification, les notifications et l'orchestrateur ne dupliquent pas la logique de connexion. La logique SQL propre aux pipelines peut rester dans les modules métier existants. Ne crée pas de couche d'abstraction excessive.

### Évolution du schéma et préservation des données

- Inspecte le schéma SQLite existant avant toute modification.
- Ne supprime ni ne recrée jamais `projet.db` pour mettre à jour le schéma.
- Toute création ou modification de table est idempotente.
- Utilise des migrations simples et versionnées (par exemple `PRAGMA user_version`), ou une stratégie équivalente clairement documentée.
- Crée une sauvegarde de la base existante avant toute modification structurelle.
- Préserve les données métier déjà présentes et ne les modifie pas sans justification explicite.
- Teste les migrations sur une copie temporaire de la base originale avant de les appliquer à la base de travail, puis vérifie que les tables, colonnes, index et relations nécessaires sont toujours disponibles.

**Règles impératives :**
- Une seule base `projet.db`.
- Requêtes SQL **toujours paramétrées** (jamais de f-string dans le SQL).
- Transactions explicites et courtes, jamais de transaction longue.
- Connexions fermées correctement (`try/finally` ou gestionnaire de contexte).
- **Une connexion par thread** : ne jamais partager une connexion SQLite entre threads.
- Délai de verrouillage raisonnable (`timeout=30`).
- Active WAL (`PRAGMA journal_mode=WAL`) seulement après avoir vérifié qu'il est compatible avec les opérations existantes.
- `PRAGMA foreign_keys=ON` à chaque connexion s'il existe des clés étrangères.

## 11. Notifications internes

- Une notification d'erreur est créée **uniquement à l'échec définitif** d'une étape, après épuisement de toutes les tentatives. Les tentatives intermédiaires ne génèrent aucune notification.
- Une nouvelle alerte machine `ACTIVE` dans `gold_alertes` génère une notification interne.
- La déduplication des alertes repose sur les identifiants et mécanismes existants dans `alertes_envoyees`, après inspection de son schéma réel. Une nouvelle exécution ne recrée pas la notification d'une alerte déjà notifiée.
- Lorsqu'un run met des fichiers en quarantaine, crée **une seule** notification de niveau `info` pour ce run, qui résume le nombre de fichiers rejetés (pas une notification par fichier).
- Niveaux : `erreur`, `alerte machine`, `info`.
- Page dédiée : cartes triées par date, badge du nombre de notifications non lues dans le menu, bouton « marquer comme lu ».
- Les règles de déduplication sont testées.

## 12. Connexion simple (la sécurité avancée est hors périmètre)

La sécurité avancée de l'application est prise en charge par d'autres personnes : **ne développe aucune fonction de sécurité supplémentaire**. L'application ne comporte qu'une connexion simple.

- Une page de connexion ; toutes les autres pages et routes JSON exigent d'être connecté.
- Un seul niveau d'accès : tout utilisateur connecté peut lancer un run et consulter toutes les pages. Les rôles ne bloquent plus rien : si la colonne `role` existe déjà en base et dans le code, laisse-la telle quelle, mais supprime le contrôle qui réserve le lancement à `admin` et adapte les tests concernés.
- Mots de passe hachés, jamais en clair, aucun mot de passe par défaut. `creer_utilisateur.py` crée un utilisateur (mot de passe saisi de façon interactive).
- Session par cookie signé avec `SECRET_KEY` lue dans `.env`, déconnexion explicite.
- **À retirer du code** (déjà implémenté aux jalons précédents, mais hors périmètre) :
  - la protection CSRF (jeton de session, vérification sur les POST, envoi du jeton par le JavaScript et par les formulaires) ;
  - la limitation des tentatives de connexion (compteur d'échecs, blocage temporaire) ;
  - les en-têtes de sécurité (`Content-Security-Policy`, `X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy`, `Permissions-Policy`).
  Supprime le code, la configuration associée dans `app/config.py`, les champs cachés des gabarits et les tests correspondants (CSRF, blocage des connexions, en-têtes, rôles). Vérifie ensuite que la connexion, la déconnexion, le lancement d'un run et toutes les pages fonctionnent toujours.
- **Garde** `Cache-Control: no-store` sur les routes `/api/*` : ce n'est pas de la sécurité, mais cela évite que le navigateur réutilise une ancienne réponse pendant le suivi en direct.
- Le journal d'audit existant (`journal_actions`) n'est pas concerné par ce retrait : laisse-le tel quel, sans l'étendre.
- Garde le JavaScript et le CSS dans des fichiers séparés (`static/js/`, `static/css/`), sans code en ligne dans les gabarits : c'est une question de lisibilité, plus de sécurité.
- Lancer Flask avec `debug=False` et `use_reloader=False`, en un seul processus.
- Aucun secret dans l'archive livrée : seul `.env.example` est fourni. **La base livrée ne contient aucun utilisateur de test.**
- Pas de page « Journal » : la table `journal_actions` peut rester, mais aucune page ne l'affiche.

## 13. Interface utilisateur

### 13.1 Page « Lancer »
- Les étapes sont des **cartes séparées** (espacement net, jamais collées), reliées par des flèches : Landing → Bronze → Validation → Silver → Gold → Alertes.
- Une carte **Quarantaine** sous Validation, visible seulement si un fichier est rejeté.
- Couleur selon l'état : en attente = gris ; en cours = bleu avec légère pulsation ; réussie = vert ; échouée = rouge ; réessai = orange (« tentative 2/3 ») ; quarantaine = violet ; ignorée = gris clair barré.
- Chaque carte affiche nom, état, durée et lignes. Au survol : infobulle (heure de début, durée, tentatives, erreur éventuelle).
- Mise à jour en direct sans recharger : `fetch('/api/runs/<id>')` toutes les 1 à 2 secondes pendant le run.
- Le bouton « Lancer » est désactivé pendant un run. Les champs du formulaire apparaissent selon le mode choisi.
- La couleur n'est jamais le seul indicateur : ajoute un texte ou une icône.

### 13.2 Page « Exécutions »
Tableau des runs (date, mode, utilisateur, statut en badge coloré, durée, SLA). Détail des étapes et logs au clic.

### 13.3 Page « Notifications »
Voir la section 11.

### 13.4 Page « Données » (consultation en lecture seule)

Une page pour **voir les données elles-mêmes**, distincte du Dashboard (qui montre des indicateurs). Un sélecteur (onglets ou liste) permet de choisir le jeu de données :

| Jeu de données | Source | Filtres et tris utiles |
|---|---|---|
| Relevés (Silver) | `silver_lectures` | machine, type, plage de dates, recherche par identifiant ; tri par colonne |
| Machines | `silver_machines` | type, recherche |
| Statistiques journalières (Gold) | `gold_stats_journalieres` | plage de dates |
| Alertes machines | `gold_alertes` | statut (ACTIVE ou autre), machine |
| Qualité des données | `gold_qualite` | tri par date |
| Quarantaine | fichiers de la quarantaine avec leur rapport `.erreurs.txt` | catégorie, date ; affiche la cause du rejet |
| Fichiers chargés | `registre_fichiers_charges` | tri par date |

Règles :
- **Lecture seule** : aucune modification possible depuis cette page. Utilise une connexion SQLite en lecture seule (`mode=ro`).
- **Pagination côté serveur** (50 lignes par page par défaut, 200 au maximum), nombre total de lignes affiché, tri par colonne, états vides propres.
- Les noms de tables et de colonnes proviennent d'une **liste blanche** définie dans le code, jamais du texte envoyé par le navigateur ; les valeurs de filtre sont des paramètres SQL.
- Colonnes numériques alignées à droite, dates lisibles, `monospace` pour les identifiants.
- Routes JSON protégées par la connexion (ex. `GET /api/donnees/<jeu>?page=&tri=&filtre=`), JavaScript dans `static/js/donnees.js`.
- Pas d'export CSV (non demandé).

### 13.5 Page « Dashboard »
5 à 6 graphiques Chart.js avec infobulles au survol (nom et valeur) :
1. exécutions par statut ;
2. lignes valides contre rejetées par jour ;
3. fichiers rejetés par catégorie ;
4. alertes par machine ou par type ;
5. santé par type de machine ;
6. durée des runs.

Reprends les requêtes SQL de `metabase/cards/`. **Ignore les cartes qui dépendent de tables ou de fonctions supprimées** et signale-les dans le résumé. Affiche un état vide propre s'il n'y a pas de données.

### 13.6 Design
Thème « industrie / capteurs », sobre et lisible. Variables CSS en tête de `style.css` :

```css
:root {
  --fond: #eef1f4;
  --carte: #ffffff;
  --texte: #1c2833;
  --menu: #1c2833;
  --primaire: #2f6f9f;
  --donnees: #1fa3a3;
  --ok: #3aa655;
  --attention: #f5a623;
  --erreur: #d64545;
  --quarantaine: #7e57c2;
}
```

`system-ui` pour le texte, `monospace` pour les logs et les chiffres. Menu latéral sombre (Lancer, Exécutions, Données, Notifications, Dashboard) avec le nom de l'utilisateur et la déconnexion. Cartes arrondies à l'ombre légère, interface responsive, un seul gabarit `base.html`. Interface en français. Les couleurs d'état sont identiques partout (cartes, badges, notifications).

## 14. Standards de qualité

- Code lisible : fonctions courtes, noms explicites, docstrings en français, pas de code mort ni de duplication.
- Séparation nette entre logique métier, routes Flask et accès à la base.
- Aucune trace Python affichée à l'utilisateur : messages clairs en français, détails dans les logs serveur.
- Accessibilité de base : contrastes suffisants, `label` sur les champs, couleur jamais seul indicateur.
- Configuration centralisée dans `app/config.py`.
- Ne rien ajouter qui n'est pas demandé (pas de parallélisme, de multi-serveur, d'export CSV ni de gestion avancée des utilisateurs).

## 15. Tests (pytest)

Chaque test vérifie réellement le comportement (pas de test factice) :

1. retry et timeout de l'exécuteur ;
2. étapes `ignoree` après un échec ;
3. idempotence : aucun rechargement d'un fichier déjà chargé ;
4. `backfill_dates` ;
5. `backfill_manquants` ;
6. notifications sans doublon ;
7. accès refusé sans session ;
8. protection `../` dans `reprocess_fichier` ;
9. `reprocess_categorie` : seuls les fichiers de la catégorie choisie sont retraités ;
10. `reprocess_fichier` : seul le fichier choisi est retraité, avec vérification stricte de son identité ;
11. un fichier invalide ne bloque pas le traitement des fichiers valides ;
12. un timeout ne permet aucune écriture tardive après la déclaration de l'échec ;
13. une notification d'erreur n'est créée qu'une seule fois, après l'échec définitif ;
14. une alerte machine déjà notifiée ne génère pas de doublon lors d'une nouvelle exécution ;
15. une migration de schéma préserve les données existantes (testée sur une copie) ;
16. page « Données » : jeu inconnu refusé, pagination bornée, tri et filtre sur colonnes de la liste blanche uniquement, lecture seule.

Supprime les tests de CSRF, de blocage des connexions, d'en-têtes de sécurité et de rôles, devenus sans objet. Conserve les tests de connexion de base (identifiants corrects, identifiants refusés, accès refusé sans session). **Aucun nouveau test de sécurité n'est à écrire.**

Les anciens tests encore pertinents continuent de passer. Ceux qui dépendent des composants supprimés sont adaptés ou supprimés. Les tests utilisent une base SQLite temporaire, jamais `projet.db`.

## 16. Jalons

À chaque jalon, lance les tests et corrige avant de continuer.

1. Inspection et plan (étape 0).
2. Nettoyage et restructuration, y compris `environment.yml` et `requirements.txt`.
3. Nouvelles tables (`etapes_run`, `notifications`, `utilisateurs`, `journal_actions`).
4. `executeur.py` et ses tests.
5. `pipelines/principal.py` avec les 5 modes.
6. Notifications.
7. Authentification et sécurité.
8. Pages Lancer, Exécutions, Données, Notifications.
9. Dashboard.
10. Tests globaux, README, vérification de bout en bout.

### Règle de validation des jalons

- Termine entièrement un jalon avant de passer au suivant.
- Exécute les tests pertinents après chaque jalon et corrige les échecs avant de continuer.
- Ne déclare jamais un jalon terminé si ses tests n'ont pas été exécutés. Ne simule jamais un résultat de test et n'annonce jamais un succès non vérifié.
- À la fin des jalons 1 à 4, **arrête obligatoirement toute modification** et fournis un rapport détaillé : fichiers créés, modifiés et supprimés, tests exécutés et résultats réels, problèmes restants, décisions techniques.
- Attends une instruction explicite avant le jalon 5. N'anticipe pas les jalons 5 à 10.

## 17. Critères d'acceptation

- [ ] `conda env create -f environment.yml` puis `python -m app` fonctionnent sur une machine propre.
- [ ] La connexion est obligatoire : aucune page n'est accessible sans session, et la base livrée ne contient aucun utilisateur de test.
- [ ] Un run complet fonctionne et les cartes changent de couleur en direct.
- [ ] Un fichier invalide va en quarantaine et crée une notification.
- [ ] Chaque mode de backfill fonctionne et est idempotent.
- [ ] Le dashboard affiche des infobulles au survol.
- [ ] La page « Données » permet de consulter les 7 jeux de données en lecture seule, avec pagination, tri et filtres.
- [ ] Tous les tests pytest passent.
- [ ] Aucun composant Airflow, n8n, Metabase, Docker, Celery, Redis ou PostgreSQL, aucune ingestion API externe et aucun mécanisme de streaming ne subsistent. Les routes JSON internes de Flask nécessaires à l'interface (ex. `/api/runs/<id>`) sont autorisées.
- [ ] Un fichier invalide ne bloque pas le traitement des fichiers valides.
- [ ] Après un timeout, aucune écriture tardive n'est effectuée.

## 18. Livrable final

1. Une archive ZIP du projet final, prête à lancer.
2. Un résumé écrit : fichiers supprimés (avec justification), créés (avec rôle), modifiés (avec nature de la modification) ; commandes d'installation, de lancement et de test ; points non terminés ou à vérifier, avec une explication honnête.

## 19. Règles de comportement

1. Ne jamais inventer un nom de fonction, de table ou de colonne : inspecte d'abord, code ensuite.
2. Signaler explicitement chaque nouveau module ou nouvelle table.
3. Tester après chaque jalon.
4. Documenter les limites de tes choix techniques, surtout pour le timeout.
5. Ne pas attendre de confirmation après le plan de l'étape 0.
6. Français pour l'interface, les docstrings et les messages ; l'anglais est toléré pour les noms techniques déjà présents dans l'original.
7. Ne pas ajouter de fonctionnalité non demandée.
8. En cas d'ambiguïté dans le projet original, choisis l'option la plus simple et documente-la dans le README.

## 20. Travail exclusivement local — Git interdit

Le projet est développé et modifié uniquement dans l'environnement local. **Git est totalement interdit pour cette mission.**

- N'exécute aucune commande `git` (`init`, `clone`, `status`, `add`, `commit`, `push`, `pull`, `fetch`, `branch`, `remote`, ni aucune autre).
- Ne crée aucun dépôt local ou distant, aucune configuration Git (y compris `.gitignore`), et ne connecte pas le projet à GitHub, GitLab ou une autre plateforme.
- Ne procède à aucun déploiement ni publication externe.
- Si un dossier `.git` est présent dans l'archive, laisse-le strictement intact et ne l'utilise pas.
- La livraison finale est uniquement une archive ZIP du projet et un rapport écrit.

---

**Commence par l'étape 0 et les jalons 1 à 4. Ensuite, arrête-toi et résume ce qui est fait, ce qui reste et les problèmes rencontrés ; je te dirai de continuer avec les jalons 5 à 7, puis 8 à 10.**