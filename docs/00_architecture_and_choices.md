# 00 — Architecture et choix techniques

> Ce document est mis à jour au fil du projet. Chaque choix est présenté avec sa justification et les alternatives écartées.

## 1. Objectif

Concevoir une plateforme de **Big Data Observability** qui surveille la qualité du dataset *US Accidents (2016–2023)* :
profiler les données, contrôler leur qualité avec des règles mesurables, détecter anomalies et dérives, générer des alertes
et exposer le tout dans un tableau de bord Power BI.

## 2. Architecture

```mermaid
flowchart LR
    A[CSV Kaggle] --> B[Couche bronze<br/>Parquet, colonnes en string]
    B --> C[Simulateur de micro-batches<br/>1 lot par mois de start_time]
    C --> D[Moteur de règles qualité<br/>5 dimensions]
    C --> E[Détection d'anomalies et de dérive<br/>volume, PSI/KS, outliers]
    D --> F[Tables de métriques]
    E --> G[Anomalies et alertes]
    F --> H[exports/]
    G --> H
    H --> I[Dashboard Power BI]
```

| Couche | Rôle | Format |
|---|---|---|
| Bronze | Copie fidèle du CSV, aucune transformation de valeur | Parquet partitionné par année/mois de `start_time` |
| Métriques | Résultats par lot : score, règles, complétude, anomalies, alertes | Tables Parquet/CSV dans `exports/` |
| Présentation | Visualisation | Power BI Desktop |

## 3. Choix techniques

| Besoin | Choix | Alternatives étudiées |
|---|---|---|
| Moteur principal | **PySpark en mode local** | Pandas, Polars, DuckDB |
| Moteur de comparaison | **DuckDB** (ou Polars) | — |
| Stockage | **Parquet partitionné** sur volume local | CSV, HDFS |
| Environnement | **Docker + WSL2** | Machine virtuelle |
| Orchestration | **Makefile + `docker compose run`** | Airflow, Prefect |
| Tableau de bord | **Power BI Desktop** | imposé par le sujet |

### 3.1 Spark comme moteur principal

- Spark a été étudié en cours et son API (DataFrame, fonctions de fenêtre, `approxQuantile`) couvre les besoins du profilage et des règles.
- Le même code peut s'exécuter sur un cluster sans réécriture : c'est l'intérêt d'une approche « Big Data » même si le dataset (~3 Go) tient sur une machine.
- **Limite assumée** : sur un seul poste, un moteur mono-nœud comme DuckDB peut être plus rapide. Cette comparaison fait partie des expérimentations (`06_experiments.md`) pour justifier le choix avec des mesures.

### 3.2 Parquet plutôt que CSV, et pas de HDFS

- Parquet est **colonnaire et compressé** : une règle qui lit 2 colonnes ne lit pas les 46. Le partitionnement permet aussi de ne lire que le mois traité par un micro-batch.
- **Pas de HDFS** : sur une seule machine, un cluster HDFS (NameNode, DataNode, réplication) ajoute de la complexité et de la consommation mémoire sans bénéfice. Spark lit les chemins par URI : passer à `hdfs://` ou à un stockage objet (S3) en production ne demande qu'un changement de chemin.

### 3.3 Couche bronze : toutes les colonnes en `string`

- La conformité des formats et des types (dimension *Conformity*) ne se mesure que sur le **texte brut**. Avec une inférence de types, une seule valeur invalide change le type de toute la colonne ; avec un schéma imposé, les valeurs invalides deviennent `NULL`. Dans les deux cas on ne distingue plus une valeur *absente* d'une valeur *invalide*, alors que c'est précisément ce que l'on cherche à mesurer.
- Les types attendus sont décrits dans `config/schema.yml` (contrat de données). Les règles de conformité comparent les valeurs brutes à ce contrat ; ce même contrat servira à détecter les changements de schéma.

### 3.4 Noms de colonnes normalisés

- Parquet refuse certains caractères (`(`, `)`, espaces) : `Distance(mi)` devient `distance_mi`, `Humidity(%)` devient `humidity_pct`, etc.
- La correspondance complète est dans `config/schema.yml` (champs `source` et `name`). Les colonnes inconnues sont converties automatiquement en snake_case.

### 3.5 Partitionnement par année et mois de `start_time`

- Le CSV n'a pas de date d'ingestion : le **temps d'événement** (`start_time`) sert à ordonner les données et à simuler l'arrivée progressive des lots.
- Un lot mensuel (~96 lots) correspond exactement à une partition Parquet : lecture ciblée, taille de lot raisonnable, saisonnalité visible pour la détection d'anomalies.
- Les lignes dont `start_time` est illisible sont conservées dans la partition `__HIVE_DEFAULT_PARTITION__` au lieu d'être supprimées : elles sont elles-mêmes une erreur de qualité à mesurer.

### 3.6 Mode ANSI désactivé

- Spark 4 active le mode ANSI par défaut : un `cast` invalide lève alors une erreur. Pour compter les valeurs non conformes, on veut qu'un `cast` invalide retourne `NULL`. Le paramètre `spark.sql.ansi.enabled=false` est fixé dans `src/common/spark.py`.

### 3.7 Docker + WSL2 plutôt qu'une machine virtuelle

- **Léger** : les conteneurs partagent le noyau de WSL2, sans système invité complet. Plus de mémoire reste disponible pour Spark.
- **Reproductible** : le `Dockerfile` fige Java, Python et les versions des bibliothèques (`requirements.txt`). Une personne qui clone le dépôt obtient le même environnement avec `make build`.
- **Pratique** : le code et les données sont montés en volume, donc pas de copie vers une VM. Le conteneur s'exécute avec l'UID de l'utilisateur pour ne pas créer de fichiers appartenant à `root`.
- Le dépôt reste dans le système de fichiers WSL (pas sous `/mnt/c`) car les accès disque y sont nettement plus rapides.

### 3.8 Image et conteneurs : comment l'environnement est réellement utilisé

Il est utile de distinguer les deux notions, car elles n'ont pas le même cycle de vie dans ce projet.

| Notion | Rôle | Cycle de vie |
|---|---|---|
| **Image** (`dq-observability:latest`) | Environnement figé : Python 3.13, Java, PySpark, DuckDB, bibliothèques épinglées dans `requirements.txt` | Construite **une seule fois** par `make build` ; reconstruite uniquement si `Dockerfile` ou `requirements.txt` change |
| **Conteneur** | Exécution jetable d'une commande | Créé puis **supprimé** (`--rm`) à chaque `make convert`, `make profile`, `make test`… |

Le code et les données ne sont pas copiés dans l'image : le dépôt est **monté en volume** (`volumes: - .:/app`),
donc le conteneur lit les fichiers de l'hôte en direct. Conséquences pratiques :

- modifier un fichier Python ne demande **aucune reconstruction** de l'image ;
- `data/`, `results/` et `exports/` survivent à la disparition du conteneur, puisqu'ils résident sur l'hôte.
  Tout ce qu'un conteneur écrirait hors de `/app` serait perdu à sa sortie ;
- le conteneur s'exécute avec l'UID de l'utilisateur hôte (`scripts/docker-entrypoint.sh`), donc les fichiers
  produits appartiennent à l'utilisateur et non à `root`.

**Livrable** : il n'y a pas d'image à publier en fin de projet. Le `Dockerfile` versionné *est* le livrable :
`git clone` puis `make build` reconstruit un environnement identique. Une image poussée sur un registre
serait moins reproductible qu'une recette lisible et versionnée.

### 3.9 Orchestration minimale

- Un `Makefile` appelle `docker compose run`. Airflow ou Prefect seraient disproportionnés pour un projet individuel de 7 jours ; la boucle de micro-batches est gérée directement par le pipeline.

## 4. Mesures de la conversion CSV → Parquet

Mesures relevées dans `results/conversion_stats.json`.

| Mesure | Valeur |
|---|---|
| Nombre de lignes | **7 728 394** |
| Nombre de colonnes | 46 (+ 2 colonnes de partition) |
| Taille CSV | 3 058 Mo |
| Taille Parquet | 796 Mo |
| Ratio de compression | **3,84×** |
| Durée | 154 s |
| Mémoire maximale | 6 136 Mo |
| Partitions écrites | 87 (= 87 mois, janvier 2016 → mars 2023) |
| Colonnes du contrat absentes du CSV | aucune |
| Colonnes du CSV absentes du contrat | aucune |

Le gain de 3,84× s'explique par le stockage colonnaire et l'encodage par dictionnaire : les colonnes
très répétitives (`state`, `weather_condition`, les 13 colonnes booléennes) ne stockent chaque valeur
qu'une fois, avec de simples références entières, le tout compressé en Snappy.

## 5. Journal des décisions

| Date | Décision | Raison |
|---|---|---|
| 2026-11-18 | Spark local + DuckDB en comparaison | Cohérence avec le cours, comparaison mesurée |
| 2026-11-18 | Bronze en `string` | Mesurer la conformité sur le texte brut |
| 2026-11-18 | Lots mensuels sur `start_time` | Pas de date d'ingestion dans les données |
| 2026-11-18 | ANSI off | Un `cast` invalide doit donner `NULL` |