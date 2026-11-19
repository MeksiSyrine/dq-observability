# 04 — Partie 4 : Traitement Big Data

_Statut : à faire (jour 4). Les choix d'architecture sont dans `00_architecture_and_choices.md`._

## 1. Approche de traitement

_Spark local en micro-batches, lecture d'une partition par lot._

## 2. Simulation des micro-batches

| Paramètre | Valeur | Justification |
|---|---|---|
| Colonne de découpage | `start_time` | |
| Taille d'un lot | 1 mois | |
| Nombre de lots | | |
| Ordre de traitement | chronologique | |

## 3. Boucle de traitement

_Pour chaque lot : lecture → règles → métriques → anomalies → écriture des tables._

## 4. Tables produites

| Table | Contenu | Clé |
|---|---|---|
| `batch_metrics` | | |
| `rule_results` | | |
| `attribute_completeness` | | |
| `anomalies` | | |
| `alerts` | | |

## 5. Mesure des performances

_Temps et mémoire par lot (`common/timing.py`). Les résultats complets sont dans `06_experiments.md`._

## 6. Choix et justifications

| Choix | Justification | Alternatives écartées |
|---|---|---|
| | | |
