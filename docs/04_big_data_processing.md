# 04 — Partie 4 : Traitement Big Data

Les choix d'architecture généraux (Spark, Parquet, Docker) sont justifiés dans
`00_architecture_and_choices.md`. Ce document traite du **traitement par micro-lots** lui-même.

## 1. Approche retenue

Le sujet demande de « simuler l'arrivée progressive des données en plusieurs lots (micro-batches) » et
de « mettre en place le calcul périodique des indicateurs de qualité ». La plateforme traite donc le
dataset comme un flux de lots mensuels, traités dans l'ordre chronologique, chacun comme s'il venait
d'arriver.

```
pour chaque lot (ordre chronologique) :
    lire la partition du mois          (1 lecture ciblée)
    évaluer les 49 règles              (2 jobs Spark)
    mesurer la complétude des 46 colonnes  (1 job Spark)
    calculer les scores
    ajouter les lignes aux tables de sortie
```

## 2. Découpage en micro-lots

| Paramètre | Valeur | Justification |
|---|---|---|
| Colonne de découpage | `start_time` | Le dataset n'a **aucune date d'ingestion**. Le temps d'événement est la seule chronologie disponible. |
| Taille d'un lot | 1 mois | Correspond exactement à une partition Parquet : la lecture d'un lot ne touche qu'un répertoire. |
| Nombre de lots | **87** | Janvier 2016 → mars 2023, sans trou. |
| Ordre | chronologique croissant | Un détecteur de dérive doit voir l'historique dans l'ordre où il se serait présenté. |
| Taille observée | 7 à 196 687 lignes | Très inégale : la volumétrie a été multipliée par trois sur la période. |

Le découpage mensuel n'est pas qu'une commodité : il aligne **la granularité du traitement sur la
granularité du stockage**. Un lot hebdomadaire aurait obligé à lire une partition entière pour n'en
garder qu'un quart, et un lot annuel n'aurait laissé que 8 points à une détection de dérive.

Les enregistrements sans `start_time` exploitable seraient traités en dernier, dans un lot `undated`
plutôt que supprimés (règle inscrite dans `CLAUDE.md`). Le dataset n'en contient aucun.

## 3. Tables produites

Cinq fichiers CSV dans `exports/`, lus directement par Power BI.

| Table | Lignes | Contenu |
|---|---|---|
| `batch_metrics` | 87 | une ligne par lot : volume, score global, score et enregistrements concernés par dimension, durée, mémoire |
| `rule_results` | 4 263 | 87 × 49 : résultat détaillé de chaque règle sur chaque lot |
| `attribute_completeness` | 4 002 | 87 × 46 : taux de complétude par attribut et par lot (exigé par le tableau de bord) |
| `anomalies` | 27 579 | une ligne par évaluation de détecteur (partie 3) |
| `alerts` | 156 | une ligne par alerte, dédupliquée (partie 3) |

Les comptes `87 × 49 + 1` et `87 × 46 + 1` ont servi de contrôle d'intégrité : aucun lot n'a été
sauté ni traité deux fois. Ces contrôles sont désormais automatisés dans `scripts/verify.py`
(`make verify`), qui relit les fichiers produits et les confronte entre eux — 22 contrôles.

## 4. Reprise d'exécution

Un lot est considéré traité lorsque sa ligne figure dans `batch_metrics`, écrite **en dernier**. Une
exécution interrompue reprend donc là où elle s'est arrêtée, sans doublon, et `--overwrite` permet de
recalculer une plage. Sur une boucle de 87 lots et dix minutes, repartir de zéro à chaque incident
serait inacceptable.

## 5. Performances mesurées

**87 lots, 7 728 394 enregistrements, 580,4 s** (4 cœurs, 6 Go de mémoire Spark, conteneur Docker).

### 5.1 Le coût fixe par lot domine

Régression linéaire sur les 86 lots suivant le premier (`durée = a + b × lignes`) :

```
a = 3,46 s par lot          (coût fixe : planification Spark, lecture des métadonnées, 3 jobs)
b = 33,4 s par million de lignes   (coût marginal : le traitement réel)
```

Au lot médian (78 135 lignes), **57 % du temps est du coût fixe**. Le débit observé le confirme :

| Taille du lot | Nombre de lots | Débit médian |
|---|---|---|
| < 20 000 lignes | 5 | **791 lignes/s** |
| 20 000 – 60 000 | 17 | 8 698 lignes/s |
| 60 000 – 100 000 | 38 | 14 903 lignes/s |
| > 100 000 | 27 | **17 540 lignes/s** |

Un facteur 22 entre les petits et les gros lots, à code identique. C'est la leçon centrale de cette
partie : **en micro-lots, la taille du lot compte autant que le volume total**. Spark est conçu pour
amortir un coût de planification sur beaucoup de données ; un lot de 7 lignes paie le même prix
d'entrée qu'un lot de 196 687.

### 5.2 Alternative étudiée : une passe unique groupée par mois

Une seule passe sur le dataset, avec `GROUP BY (start_year, start_month)`, produirait les mêmes
métriques par mois. L'exécution globale des règles sur les 7,7 millions de lignes prend **82,5 s**,
contre **580,4 s** pour la boucle de 87 lots.

L'écart s'explique presque entièrement par le coût fixe : 87 × 3,46 s ≈ **301 s** de planification pure.
(La comparaison n'est pas parfaitement équivalente : la boucle effectue trois jobs Spark par lot,
l'exécution globale deux, puisqu'elle ne calcule pas la complétude par attribut.)

**La passe unique a néanmoins été écartée**, pour trois raisons :

1. Le sujet demande explicitement de **simuler l'arrivée progressive** des données. Une agrégation
   globale ne simule aucune arrivée : elle suppose que tout est déjà là.
2. Les **durées par lot** sont la matière première de l'expérience A (performances selon le volume).
   Une passe unique ne produit qu'un seul chiffre.
3. La **détection d'anomalies est séquentielle** : une fenêtre glissante compare un lot aux lots
   précédents. Cela n'a de sens que si les lots sont traités dans l'ordre.

Le surcoût de 7× est donc le prix du réalisme, et il est documenté comme tel plutôt que subi.

Ce découpage porte sur le **temps**, pas sur les règles : à l'intérieur d'un lot, le moteur évalue
les 49 règles en une seule agrégation. Une passe par règle, ou pire par colonne, serait un défaut de
conception et non un arbitrage — c'est écrit comme tel dans `CLAUDE.md`.

### 5.3 Deux limites de mesure

Elles conditionnent le protocole des expérimentations (`06_experiments.md`).

**a) Chauffe de la JVM.** Le premier lot met **11,4 s** pour 7 lignes, contre une médiane de 5,6 s pour
les neuf suivants, bien plus volumineux. Soit un facteur 2 dû au démarrage de la JVM et à la
compilation du code généré. Toute mesure de temps doit donc **écarter une exécution de chauffe**.

**b) `peak_rss_mb` est un maximum cumulé.** La JVM ne restitue pas la mémoire au système : la colonne
croît presque continûment sur une exécution (1 213 Mo au premier lot, 3 990 Mo au dernier). Elle
mesure le **point haut atteint depuis le début**, pas le coût propre d'un lot. Pour comparer des
configurations, chacune doit donc s'exécuter dans un **processus séparé**.

Ce second effet explique aussi la dérive des durées : la médiane passe de 5,4 s sur les lots 2 à 44 à
6,5 s sur les lots 45 à 87. Les lots y sont plus gros (médiane 68 257 contre 129 264 lignes), mais la
pression mémoire croissante y contribue également.

## 6. Du lot simulé au flux réel

La section 1 dit que la plateforme **simule** l'arrivée progressive des données. Le proof of concept
de `docs/09` remplace la simulation par une arrivée réelle : les lignes d'un mois sont publiées dans
un topic Kafka, et Spark Structured Streaming les consomme en micro-lots.

L'intérêt n'est pas le streaming en soi, c'est ce qu'il **vérifie**. Le consommateur appelle
`evaluate_batch` **à l'intérieur de `foreachBatch`**, avec exactement les mêmes arguments que la
boucle de la section 1 : dans `foreachBatch`, un micro-lot Structured Streaming *est* un DataFrame
statique ordinaire. Le moteur de règles n'a donc pas été modifié d'une ligne, et un test vérifie
mécaniquement qu'il s'agit bien de sa fonction et non d'une copie.

Résultat sur 2020-07 : **35 229 lignes, 8 micro-lots, score global identique au dernier chiffre**
(0,978676652715064 des deux côtés) et `failed_count` identique sur les 49 règles.

**Un point de méthode propre à cette partie : les scores de micro-lots ne se moyennent pas.** Les
8 micro-lots scorent entre 0,9780 et 0,9922 alors que le mois entier vaut 0,978677. La vérification
additionne donc les compteurs de chaque règle et recalcule le score avec `conformity_rate` et les
fonctions du moteur ; des compteurs égaux donnent alors un score *exactement* égal. C'est la même
propriété qui a fait écarter le score par enregistrement (`02`, §4) et qui impose la pondération par
volume dans le tableau de bord (`05`) : **un score est un rapport, pas une moyenne.** Trois couches
différentes, la même contrainte.

Et un résultat qui n'était pas recherché : la vérification prouve que **47 règles sur 49 sont
indifférentes au transport**, et prouve que les deux autres **ne peuvent pas l'être**. La portée de
`UNIQ_ID` et `UNIQ_ROW` est l'ensemble, pas la ligne : un doublon dont les deux copies tombent dans
des micro-lots différents est invisible à une règle dont la fenêtre est le micro-lot. Le découpage en
micro-lots, étudié ici comme un coût de performance, est donc aussi une **frontière sémantique** —
les règles à portée de ligne composent sous le micro-batching, les règles à portée d'ensemble non.

Le PoC reste en marge du pipeline et ne le remplace pas : Kafka vit dans un `docker-compose.kafka.yml`
séparé, et le pipeline fonctionne Kafka arrêté. Les limites de cette vérification — exactly-once sous
panne, topic multi-partitions — sont énoncées dans `docs/09`.

## 7. Choix et justifications — résumé

| Choix | Justification | Alternative écartée |
|---|---|---|
| Lot = 1 mois d'événements | Aligné sur la partition Parquet ; 87 points pour la détection de dérive | Lot hebdomadaire (lecture inefficace), annuel (8 points) |
| Ordre chronologique | Indispensable à la fenêtre glissante | Ordre arbitraire ou parallèle |
| Boucle par lot | Simule l'arrivée progressive ; fournit les durées par lot | Passe unique groupée : 7× plus rapide, mais ne simule rien |
| Toutes les règles en une agrégation par lot | Le découpage porte sur le temps, pas sur les règles | Une passe par règle ou par colonne : défaut de conception |
| Reprise par `batch_metrics` | Une exécution de 10 min ne doit pas repartir de zéro | Recalcul systématique |
| Sortie en CSV | Lue directement par Power BI, sans connecteur | Base PostgreSQL (dépendance supplémentaire) |
| 3 jobs Spark par lot | Règles (2) + complétude des 46 colonnes (1), chacun en agrégation large | Une boucle par colonne : 46 parcours au lieu d'un |
| PoC de flux **en marge**, pas en remplacement | Vérifie la portabilité annoncée sans mettre en jeu le livrable ; le pipeline tourne Kafka arrêté | Remplacer la boucle par Kafka |