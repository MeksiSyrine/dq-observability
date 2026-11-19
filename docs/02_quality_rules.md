# 02 — Partie 2 : Règles de qualité des données

_Statut : à faire (jour 3)._

## 1. Principe

_Un moteur générique lit les règles dans `config/rules.yml` et produit, pour chacune :
`rule_id`, `dimension`, `failed_count`, `total_count`, `conformity_rate`, `severity`._

## 2. Catalogue des règles

| ID | Dimension | Colonne(s) | Condition | Sévérité | Poids |
|---|---|---|---|---|---|
| | Complétude | | | | |
| | Unicité | | | | |
| | Validité | | | | |
| | Cohérence | | | | |
| | Conformité | | | | |

## 3. Score global de qualité

_Formule, poids par dimension et justification._

```
score_global = Σ (poids_dimension × score_dimension)
```

## 4. Quarantaine

_Comment les enregistrements en erreur sont isolés (table, colonnes, règles associées)._

## 5. Résultats sur le dataset complet

| Dimension | Règles | Erreurs | Taux de conformité |
|---|---|---|---|
| | | | |

## 6. Choix et justifications

| Choix | Justification | Alternatives écartées |
|---|---|---|
| | | |
