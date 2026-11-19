# 06 — Expérimentations et évaluation

_Statut : à faire (jour 6)._

## 1. Protocole

_Machine (CPU, RAM, mémoire WSL), versions, nombre de répétitions, données utilisées. Toutes les mesures sont reproductibles avec `make`._

## 2. Expérience A — Performance selon le volume

| Volume (% du dataset) | Lignes | Temps (s) | Mémoire max (Mo) | Débit (lignes/s) |
|---|---|---|---|---|
| 10 % | | | | |
| 25 % | | | | |
| 50 % | | | | |
| 100 % | | | | |

## 3. Expérience B — Spark vs DuckDB

| Moteur | Temps (s) | Mémoire max (Mo) | Complexité du code | Remarques |
|---|---|---|---|---|
| Spark (local) | | | | |
| DuckDB | | | | |

## 4. Expérience C — Configurations Spark

| Configuration | Temps (s) |
|---|---|
| `local[1]` | |
| `local[2]` | |
| `local[4]` | |

## 5. Expérience D — Efficacité de la détection

_Basée sur l'injection de fautes (vérité terrain)._

| Règle / détecteur | Précision | Rappel | F1 |
|---|---|---|---|
| | | | |

Nombre et taux d'anomalies détectées : _à compléter_.

## 6. Interprétation

_Ce que montrent les résultats, ce qui est surprenant, ce que cela change au choix d'architecture._
