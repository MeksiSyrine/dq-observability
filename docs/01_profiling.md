# 01 — Partie 1 : Data Profiling

## 1. Méthode

Le profilage lit la couche bronze (Parquet partitionné, toutes colonnes en `string`) et répond
séparément à deux questions pour chaque colonne :

- la valeur est-elle **présente** ? (ni `NULL`, ni chaîne vide)
- la valeur est-elle **lisible** dans son type attendu ? (le `cast` vers le type du contrat
  `config/schema.yml` ne produit pas `NULL`)

Cette séparation est la raison d'être de la couche bronze en texte brut (voir `00_architecture_and_choices.md`) :
une valeur absente et une valeur illisible sont deux défauts de nature différente, qu'un schéma typé
confondrait en un seul `NULL`.

### Optimisation des traitements

Le code évite une boucle Python sur les 46 colonnes, qui déclencherait 46 parcours complets du
dataset. Les mesures sont groupées :

| Étape | Technique | Nombre de jobs Spark |
|---|---|---|
| Présence, cardinalité | une seule agrégation large (3 expressions × 46 colonnes) | 1 |
| Lisibilité | une agrégation (`cast` + `count` conditionnel) | 1 |
| Doublons | `countDistinct` sur l'identifiant et sur un hachage de ligne | 1 |
| Quantiles numériques | `approxQuantile` multi-colonnes (erreur relative 0,001) | 1 |
| Distributions catégorielles | colonnes repliées en paires `(colonne, valeur)` puis un seul `groupBy` | 1 |

**Résultat mesuré : 258,7 s et 4,9 Go de mémoire maximale** pour 7,7 millions de lignes
(4 cœurs, Spark local, conteneur Docker).

## 2. Caractéristiques du dataset

| Mesure | Valeur |
|---|---|
| Nombre d'enregistrements | **7 728 394** |
| Nombre d'attributs | 46 colonnes source (+ 2 colonnes de partition) |
| Période couverte | **janvier 2016 → mars 2023** |
| Mois couverts | 87 (aucun mois manquant sur la période) |
| Enregistrements sans période exploitable | 0 |
| Colonnes numériques | 13 |
| Colonnes catégorielles (cardinalité ≤ 200) | 23 |

Les 87 partitions correspondent exactement aux 87 mois de la période : la série temporelle est
continue, il n'y a aucun trou de partition.

## 3. Types de données

Le contrat de données (`config/schema.yml`) a été validé de deux façons :

1. **En-tête du CSV** comparé aux 46 colonnes déclarées → identique, aucune colonne manquante ni
   supplémentaire (`contract_columns_missing: []`, `columns_not_in_contract: []`).
2. **Lisibilité des valeurs** : `unreadable_count = 0` pour **toutes** les colonnes.

Autrement dit, chaque valeur présente se convertit sans erreur vers son type attendu. Les colonnes
`timestamp`, `double`, `int` et `boolean` sont toutes conformes à leur type.

> **Conséquence pour la partie 2** : la dimension *Conformité* obtiendra un score proche de 1 sur les
> données réelles. Ce n'est pas un défaut de la règle, c'est un constat sur le dataset.

## 4. Valeurs manquantes

Aucune colonne n'est entièrement vide et aucune ne dépasse 50 % de valeurs manquantes.

| Colonne | Taux de valeurs manquantes |
|---|---|
| `end_lat`, `end_lng` | **44,03 %** |
| `precipitation_in` | **28,51 %** |
| `wind_chill_f` | **25,87 %** |
| `wind_speed_mph` | 7,39 % |
| `visibility_mi` | 2,29 % |
| `wind_direction` | 2,27 % |
| `humidity_pct` | 2,25 % |
| `weather_condition` | 2,24 % |
| `temperature_f` | 2,12 % |
| `pressure_in` | 1,82 % |
| `weather_timestamp` | 1,56 % |
| `sunrise_sunset` et crépuscules | 0,30 % |
| `airport_code` | 0,29 % |
| `street` | 0,14 % |
| `timezone` | 0,10 % |

Deux groupes se distinguent :

- **Coordonnées de fin** (44 %) : près d'un accident sur deux n'a pas de point de fin enregistré.
  C'est la lacune la plus importante du dataset.
- **Variables météo** (2 % à 28 %) : elles proviennent de stations météo rattachées à l'accident.
  Leur absence suit la disponibilité des stations, pas celle de l'accident. `precipitation_in` et
  `wind_chill_f` sont les plus touchées car toutes les stations ne les mesurent pas.

La complétude est donc **la seule dimension qui porte un signal fort sur les données réelles**.

## 5. Doublons

| Mesure | Valeur |
|---|---|
| Identifiants distincts | 7 728 394 / 7 728 394 |
| Identifiants dupliqués | **0** |
| Lignes complètes distinctes | 7 728 394 / 7 728 394 |
| Lignes complètes dupliquées | **0** |

Le dataset ne contient **aucun doublon**, ni sur l'identifiant ni sur la ligne entière.

### Précaution technique : hachage de ligne sûr vis-à-vis des `NULL`

La comparaison des lignes complètes passe par un hachage 64 bits (`xxhash64`), qui brasse 8 octets
par ligne au lieu de 46 colonnes de texte. Les fonctions de hachage de Spark **ignorent les `NULL`** :
`xxhash64(NULL, 'x')` et `xxhash64('x', NULL)` renvoient la même valeur. Deux lignes qui ne diffèrent
que par la position d'un `NULL` seraient donc comptées comme des doublons.

La correction remplace chaque `NULL` par un marqueur de contrôle avant hachage. Le résultat publié
ci-dessus n'est pas affecté : le défaut ne pouvait que **sur**-estimer le nombre de doublons, et le
nombre mesuré est 0, donc le minimum possible. La correction devient indispensable dès que l'injection
de fautes (partie 3) introduira des `NULL`.

## 6. Distributions

### 6.1 Variables numériques

| Colonne | min | Q1 | médiane | Q3 | max |
|---|---|---|---|---|---|
| `severity` | 1,0 | 2,0 | 2,0 | 2,0 | 4,0 |
| `start_lat` | 24,55 | 33,39 | 35,82 | 40,08 | 49,00 |
| `start_lng` | −124,62 | −117,23 | −87,77 | −80,36 | −67,11 |
| `distance_mi` | 0,0 | 0,0 | 0,03 | 0,463 | 441,75 |
| `temperature_f` | **−89,0** | 49,0 | 64,0 | 76,0 | **207,0** |
| `wind_chill_f` | **−89,0** | 43,0 | 62,0 | 75,0 | **207,0** |
| `humidity_pct` | 1,0 | 48,0 | 67,0 | 84,0 | 100,0 |
| `pressure_in` | **0,0** | 29,37 | 29,86 | 30,03 | **58,63** |
| `visibility_mi` | 0,0 | 10,0 | 10,0 | 10,0 | **140,0** |
| `wind_speed_mph` | 0,0 | 4,6 | 7,0 | 10,4 | **1087,0** |
| `precipitation_in` | 0,0 | 0,0 | 0,0 | 0,0 | 36,47 |

Les valeurs en gras sont **physiquement impossibles** et constituent le principal défaut de validité
du dataset :

| Valeur observée | Réalité physique | Interprétation |
|---|---|---|
| `temperature_f` = −89 °F et 207 °F | record américain : −80 °F / 134 °F | valeur sentinelle |
| `wind_chill_f` = −89 °F et 207 °F | idem | même sentinelle |
| `pressure_in` = 0,0 inHg | pression au sol ≈ 29,9 inHg | absence codée en zéro |
| `pressure_in` = 58,63 inHg | record ≈ 32 inHg | valeur sentinelle |
| `wind_speed_mph` = 1087 mph | rafale record ≈ 253 mph | valeur sentinelle |
| `visibility_mi` = 140 mi | observations plafonnées vers 10 mi | valeur sentinelle |

**Étendue géographique** : `start_lat` ∈ [24,55 ; 49,00] et `start_lng` ∈ [−124,62 ; −67,11].
Le dataset couvre uniquement les États-Unis contigus (ni Alaska ni Hawaï). Les bornes de validité
géographique des règles de la partie 2 ont été fixées à partir de ce constat.

### 6.2 Variables catégorielles

23 colonnes ont une cardinalité inférieure ou égale à 200 et sont profilées comme catégorielles :
`source`, `state`, `timezone`, `weather_condition`, `wind_direction`, `sunrise_sunset` et les trois
crépuscules, ainsi que les 13 colonnes booléennes de points d'intérêt (`amenity`, `crossing`,
`junction`, `traffic_signal`, etc.).

Les colonnes à très forte cardinalité (`id`, `description`, `street`, `zipcode`, `city`,
`weather_timestamp`) sont exclues de ce profilage : le palmarès des valeurs les plus fréquentes n'y a
pas de sens, et le calcul serait coûteux pour un résultat inexploitable.

## 7. Valeurs aberrantes : une méthode à utiliser avec précaution

La détection par **écart interquartile** (IQR) marque comme aberrante toute valeur hors de
[Q1 − 1,5·IQR ; Q3 + 1,5·IQR]. Appliquée telle quelle aux 13 colonnes numériques, elle produit des
résultats inexploitables sur plusieurs d'entre elles.

Le taux ci-dessous rapporte le nombre de valeurs marquées au nombre de valeurs **lisibles** de la
colonne (et non au nombre total de lignes) : une valeur absente ne peut pas être aberrante.

| Colonne | Q1 | Q3 | IQR | Bornes | Taux marqué |
|---|---|---|---|---|---|
| `severity` | 2,0 | 2,0 | **0** | [2,0 ; 2,0] | **20,33 %** |
| `visibility_mi` | 10,0 | 10,0 | **0** | [10,0 ; 10,0] | **19,61 %** |
| `precipitation_in` | 0,0 | 0,0 | **0** | [0,0 ; 0,0] | 9,65 % |
| `distance_mi` | 0,0 | 0,463 | 0,463 | [−0,69 ; 1,16] | 12,50 % |
| `pressure_in` | 29,37 | 30,03 | 0,66 | [28,38 ; 31,02] | 5,84 % |
| `wind_speed_mph` | 4,6 | 10,4 | 5,8 | [−4,1 ; 19,1] | 2,94 % |
| `temperature_f` | 49,0 | 76,0 | 27,0 | [8,5 ; 116,5] | 0,67 % |
| `humidity_pct` | 48,0 | 84,0 | 36,0 | [−6,0 ; 138,0] | 0 % |
| `start_lat` / `start_lng` | — | — | — | plus larges que les données | 0 % |

Trois modes de défaillance apparaissent :

**a) IQR nul.** Pour `severity`, `visibility_mi` et `precipitation_in`, Q1 = Q3 : la distribution est
concentrée sur une seule valeur (respectivement 2, 10 et 0). Les bornes s'effondrent sur un point et
**toute valeur différente du mode est marquée**. Les 1 571 413 « aberrations » de `severity` sont en
réalité tous les accidents dont la gravité n'est pas 2 — aucune n'est un défaut. `severity` est
d'ailleurs une variable **ordinale**, pas une mesure continue : elle n'a pas sa place dans une analyse
d'aberrations numériques.

**b) Distribution très asymétrique.** `distance_mi` est concentrée près de zéro (médiane 0,03 mi), ce
qui place la borne haute à 1,16 mi. Tout embouteillage de plus de 1,2 mile est marqué, soit 12,5 %
des enregistrements, alors qu'il s'agit de valeurs parfaitement plausibles.

**c) Bornes vides de sens.** Pour `humidity_pct`, les bornes calculées [−6 ; 138] dépassent l'intervalle
physiquement possible [0 ; 100] : **aucune valeur ne peut jamais être marquée**. La méthode est aveugle,
et le taux de 0 % ne signifie pas que la colonne est saine.

### Conclusion méthodologique

L'IQR a bien marqué les vraies valeurs sentinelles (−89 °F, 207 °F, 0 inHg, 1087 mph), mais **noyées
dans un volume considérable de faux positifs** : 50 515 valeurs marquées pour `temperature_f`, dont
seule une poignée est réellement impossible. Sa **précision est donc très faible** sur ce dataset.

Deux notions doivent être distinguées, et le sont dans la suite du projet :

- **valeur aberrante statistique** : rare par rapport à la distribution observée. Pertinente uniquement
  sur une variable continue et suffisamment dispersée (`temperature_f`, `humidity_pct`).
- **valeur invalide** : hors des limites physiques ou administratives, indépendamment de la distribution.
  C'est ce que mesurent les règles de validité de la partie 2, et c'est ce qui identifie sans ambiguïté
  les valeurs sentinelles.

Les règles de la partie 2 reposent donc sur des **bornes physiques**, pas sur l'IQR. L'IQR est conservé
dans le profilage à titre descriptif, et sert de contre-exemple documenté.

## 8. Évolution du volume dans le temps

Le nombre d'enregistrements par mois est la base de la détection d'anomalies de volume (partie 3).

**La série n'est pas stationnaire** : elle passe d'environ 50 000 enregistrements par mois en 2016 à
environ 150 000 en 2022, avec une forte montée en charge initiale (janvier 2016 ne contient que
**7 enregistrements**, février 985, mars 6 330).

Baisses brutales d'un mois sur l'autre :

| Mois | Volume | Mois précédent | Variation |
|---|---|---|---|
| 2020-07 | 35 229 | 100 471 | **−65 %** |
| 2021-03 | 90 643 | 154 935 | −41 % |
| 2023-02 | 55 532 | 160 914 | −65 % |
| 2023-03 | 30 187 | 55 532 | −46 % |

Les mois 2020-07 et 2020-08 forment un creux de deux mois à environ 35 000 enregistrements, alors que
juin 2020 en comptait 100 471 et septembre 84 838 : c'est une **interruption de collecte**, pas une
baisse réelle des accidents.

### Pourquoi un z-score global ne convient pas

Un score robuste calculé sur l'ensemble de la série (médiane 76 902, MAD 21 462) ne signale que
2022-04 et 2022-12 — deux mois simplement élevés — et **ne détecte pas le creux de juillet 2020**.
Pire, janvier 2016 et ses 7 enregistrements obtient un score de seulement −2,4, sous n'importe quel
seuil raisonnable.

La cause est la tendance : en mélangeant 2016 (50 000/mois) et 2022 (150 000/mois) dans une même
référence, la dispersion devient si large qu'elle absorbe les anomalies.

Une **fenêtre glissante de 12 mois** corrige ce défaut :

| Méthode | Mois signalés |
|---|---|
| Référence globale | 2022-04, 2022-12 (2 mois, aucun creux détecté) |
| Fenêtre glissante 12 mois | 2020-07 (z = −7,0), 2020-08 (−6,7), 2022-10 (−3,5), 2023-02 (−4,1), 2023-03 (−4,8), plus la montée de fin 2020 |

Ce résultat, obtenu sur les données réelles du projet, justifie le choix de méthode retenu en
partie 3 (voir `03_anomaly_and_drift.md`).

## 9. Référence pour la détection de dérive

Le profilage sauvegarde dans `results/profiling/baseline/baseline.json` :

- les **déciles** de chaque colonne numérique — ce dont PSI et le test de Kolmogorov-Smirnov ont besoin
  pour comparer la distribution d'un lot à la référence ;
- la **fréquence relative** de chaque valeur des colonnes catégorielles, pour le test du khi-deux ou la
  divergence de Jensen-Shannon ;
- le volume mensuel (`volume_by_month.csv`), référence du détecteur de volume.

**Limite assumée** : la référence est calculée sur l'intégralité du dataset. Dans un système en
production, elle serait calculée sur une fenêtre de référence choisie puis réévaluée périodiquement,
afin de ne pas inclure les lots dérivés dans leur propre référence.

## 10. Constats clés

1. **Le dataset est propre là où on l'attendrait sale.** Zéro doublon sur 7,7 millions de lignes et
   zéro valeur illisible. Les dimensions *Unicité* et *Conformité* obtiendront un score de 1 sur les
   données réelles. L'efficacité des règles ne peut donc pas être mesurée sur ces données seules :
   c'est ce qui rend **l'injection de fautes indispensable** (partie 3) et non optionnelle.
2. **La complétude est la seule dimension à fort signal** : 44 % de coordonnées de fin absentes,
   28 % de précipitations, 26 % de refroidissement éolien.
3. **Des valeurs sentinelles existent bel et bien** : −89 °F, 207 °F, 0 inHg, 58,63 inHg, 1087 mph,
   140 mi. Elles sont détectées par des bornes physiques, pas par une méthode statistique.
4. **L'IQR est inadapté à la majorité des colonnes de ce dataset** (IQR nul, forte asymétrie, ou
   bornes hors du domaine physique). Constat documenté, et raison pour laquelle les règles de validité
   reposent sur des bornes physiques.
5. **La série temporelle n'est pas stationnaire**, ce qui disqualifie une référence globale pour la
   détection d'anomalies de volume et impose une fenêtre glissante.