# 06 — Expérimentations et évaluation

Quatre expériences, toutes produites par une seule commande :

```
make experiments                 # A, C, D puis B — environ 1 h
make experiments ARGS="A D"      # un sous-ensemble
```

Sorties dans `results/experiments/` : `experiment_a_volume.csv`, `experiment_c_cores.csv`,
`experiment_d_rules.csv`, `experiment_d_detectors.csv`, `experiment_b_backends.csv` et
`machine_spec.csv`. Chaque ligne porte un `machine_id` (empreinte de la configuration matérielle et
logicielle) qui la relie à la machine qui l'a produite.

Les chiffres ci-dessous proviennent tous de la **même exécution** (22 novembre 2026, 64 min).

## 1. Protocole

### 1.1 Machine

| | |
|---|---|
| CPU | Intel Core i7-1165G7 @ 2,80 GHz — **4 cœurs physiques, 8 logiques** (portable) |
| Mémoire | 15,5 Gio visibles par WSL2 ; conteneur sans limite mémoire |
| Système | WSL2, noyau 6.18 ; Docker 28.5 ; Debian 12 dans le conteneur |
| Logiciels | Python 3.13, OpenJDK 17.0.21, PySpark 4.3.0, DuckDB 2.0.0 |
| Spark | `driver.memory = 6g`, `shuffle.partitions = 16`, `ansi.enabled = false` |
| Données | Parquet bronze, 7 728 394 lignes, 46 colonnes `string`, 87 partitions mensuelles |

### 1.2 Règles de mesure

Elles découlent des deux limites constatées en partie 4 (`04_big_data_processing.md`, §5.3) :

1. **Un processus par configuration.** `peak_rss_mb` est le maximum atteint par le processus depuis
   son démarrage, et la JVM ne rend pas la mémoire. Mesurer deux configurations dans le même
   processus attribuerait à la seconde la mémoire de la première. Chaque configuration est donc
   lancée dans un processus Python neuf (`experiments.worker`), avec sa propre JVM.
2. **Une exécution de chauffe écartée.** Démarrage de la JVM, compilation du code généré, cache
   disque : la première exécution est 1,15 à 3,1 fois plus lente que la médiane des suivantes (le
   rapport le plus élevé sur les plus petits volumes, où ce surcoût pèse le plus). Elle est faite,
   puis jetée.
3. **Trois exécutions mesurées, médiane retenue.** Le minimum et le maximum sont conservés dans les
   fichiers pour juger de la dispersion.
4. **Le temps mesuré est celui du travail**, pas celui du démarrage : la création de la session
   Spark (7 à 16 s) est mesurée à part (`session_seconds`).
5. **Résultats déterministes vérifiés.** Les trois exécutions mesurées doivent produire exactement
   les mêmes compteurs par règle, sinon l'expérience s'arrête.

### 1.3 Fiabilité des mesures : ce qu'un portable permet de conclure

La même configuration (Spark, 100 % des données, `local[4]`) a été mesurée cinq fois au cours de la
journée, dans trois expériences :

| Session | Expérience | Médiane |
|---|---|---|
| Matin | A | 106,9 s |
| Matin | C | 85,5 s |
| Après-midi | A | 67,6 s |
| Après-midi | C | 65,2 s |
| Après-midi | B | 77,4 s |

Au sein d'une même session, les trois mesures s'étendent de 65,2 à 77,4 s, soit **19 %** d'écart
maximal ; d'une session à l'autre, l'écart atteint **58 %**. Un portable fait varier sa fréquence selon la température et l'alimentation, et la machine
virtuelle WSL a redémarré entre les deux sessions (cache disque froid). Il en découle deux règles
d'interprétation :

- on ne compare que des mesures **d'une même session** — c'est pourquoi `make experiments` les produit
  toutes en une fois ;
- un écart **inférieur à 20 %** n'est pas considéré comme significatif.

La session du matin montrait une rupture de débit entre 50 % et 100 % des données, attribuée alors à
la pression mémoire. **Elle ne s'est pas reproduite** l'après-midi : la conclusion a été retirée
plutôt que conservée sur une seule observation.

**Incidents.** La JVM s'est arrêtée deux fois sur une erreur `SIGSEGV` interne à HotSpot (une fois
dans la résolution de liens du compilateur JIT, une fois dans un fil du ramasse-miettes G1), à deux
endroits sans rapport, et jamais dans le code du projet. Une instabilité de la plateforme (JDK 17 sur
le noyau WSL) est l'explication la plus probable. Le lanceur relance une fois la configuration dans un
processus neuf ; la méthode de mesure est inchangée et le nombre de tentatives est enregistré.

## 2. Expérience A — Performance selon le volume

Moteur de règles complet (49 règles) sur des échantillons de 10, 25, 50 et 100 % du dataset,
`local[4]`.

**Échantillons matérialisés.** Un `df.sample(0.1)` à la lecture parcourt quand même 100 % des
fichiers : il masquerait précisément l'effet du volume qu'on cherche à mesurer. Chaque échantillon est
donc écrit sur disque une fois (tirage de Bernoulli, graine 42, partitionné comme le bronze), puis
relu. La préparation n'est pas chronométrée.

| Volume | Lignes | Temps médian (min–max) | Mémoire max | Débit |
|---|---|---|---|---|
| 10 % | 773 814 | 17,8 s (16,2–24,5) | 3 597 Mo | 43 593 lignes/s |
| 25 % | 1 934 306 | 35,2 s (34,3–48,2) | 4 243 Mo | 54 916 lignes/s |
| 50 % | 3 865 745 | 53,8 s (47,2–61,6) | 5 377 Mo | 71 862 lignes/s |
| 100 % | 7 728 394 | 67,6 s (64,4–74,8) | 5 754 Mo | **114 366 lignes/s** |

**Le temps croît beaucoup moins vite que le volume.** Dix fois plus de données coûtent 3,8 fois plus
de temps ; le débit est multiplié par **2,6**. Le coût marginal d'un million de lignes supplémentaire
diminue à chaque palier :

| Palier | Coût marginal |
|---|---|
| 10 → 25 % | 15,1 s par million de lignes |
| 25 → 50 % | 9,6 s par million |
| 50 → 100 % | 3,6 s par million |

C'est l'effet de coût fixe annoncé en partie 4 (§5.1), mais plus fort qu'un simple coût fixe : avec un
modèle `a + b × lignes`, le coût marginal serait constant. Ici, chaque échantillon contient le même
nombre de fichiers (un par mois, 87), simplement plus petits. Planification, lecture des
métadonnées et des pieds de fichier Parquet, lancement des tâches : tout ce travail est proportionnel
au nombre de fichiers, pas au nombre de lignes, et les petits fichiers n'occupent pas pleinement les
quatre cœurs.

Le même phénomène explique l'écart entre les deux modes d'exécution de la partie 4 :

| | Débit |
|---|---|
| Boucle de 87 micro-lots (partie 4) | 13 300 lignes/s |
| Passe unique sur 100 % (cette expérience) | 114 400 lignes/s |

**La mémoire ne suit pas le volume** : +60 % pour 10 fois plus de données. Elle est bornée par le tas
de la JVM (6 Go) et reflète le comportement du ramasse-miettes, pas la taille des données : le moteur
agrège en flux et ne charge jamais le dataset en mémoire.

## 3. Expérience C — Nombre de cœurs Spark

Même travail (49 règles, 100 % des données), `local[1]` à `local[8]`.

| Configuration | Temps médian (min–max) | Accélération | Efficacité | Mémoire max |
|---|---|---|---|---|
| `local[1]` | 111,7 s (108,7–136,8) | 1,00 | 100 % | 3 082 Mo |
| `local[2]` | 83,1 s (80,5–84,0) | 1,34 | 67 % | 5 129 Mo |
| `local[4]` | 65,2 s (64,2–68,7) | 1,71 | 43 % | 5 738 Mo |
| `local[8]` | 64,9 s (61,7–68,2) | **1,72** | 22 % | 7 410 Mo |

**La montée en charge s'arrête à 4 cœurs**, soit le nombre de cœurs **physiques**. Les 8 cœurs
logiques sont 4 cœurs physiques en hyper-threading ; ils partagent les mêmes unités de calcul. Passer
de 4 à 8 ne fait rien gagner en temps (−0,5 %, dans le bruit) et coûte **1,7 Go de mémoire** de plus,
puisque chaque tâche simultanée a ses propres tampons.

**Même avant 4 cœurs, le gain est faible.** Par la loi d'Amdahl, une accélération de 1,71 sur
4 cœurs correspond à une part non parallélisable d'environ **45 %** du temps (49 % d'après
`local[2]`). Cette part regroupe la planification, la lecture des métadonnées des 87 fichiers, la
collecte des résultats vers le pilote et le calcul de l'empreinte de ligne : c'est le même coût fixe
que celui de l'expérience A, vu sous un autre angle.

**Conséquence pour la configuration :** `local[4]` est retenu comme valeur par défaut
(`config/settings.yml`). Au-delà, on paie en mémoire sans rien gagner en temps.

## 4. Expérience D — Efficacité de la détection

Seule expérience qui mesure la **qualité** de la détection plutôt que sa vitesse. Elle repose sur la
vérité terrain produite par l'injecteur (`03_anomaly_and_drift.md`, §8).

### 4.1 Méthode : une jointure au niveau de l'enregistrement

Pour chaque lot corrompu et chaque règle, le moteur produit l'ensemble des `id` qu'elle signale
(`rules.engine.failing_rows_by_rule`), sur le lot d'origine et sur sa copie corrompue. Ces ensembles
sont joints avec `results/injection/row_faults.csv`, qui liste chaque enregistrement modifié et la
règle visée.

Les lots réels ne sont pas propres : une règle signale déjà des défauts avant toute injection. Ces
défauts sont **réels**, ce ne sont pas des faux positifs de l'injection. Ils sont donc retirés :

```
nouveaux = signalés(copie corrompue) − signalés(lot d'origine)
VP = |nouveaux ∩ vérité|    FP = |nouveaux − vérité|    FN = |vérité − signalés(copie corrompue)|
```

Une comparaison de **compteurs** (« la règle signale 1 443 lignes, on en a injecté 1 293 ») ne dirait
pas *quelles* lignes sont signalées : une règle qui manquerait 100 fautes et signalerait 100 lignes
saines obtiendrait le même compteur. La jointure par `id` l'interdit.

### 4.2 Règles : les 11 règles visées

Lot 2022-06 (129 264 enregistrements, 7 fautes, 10 343 enregistrements modifiés, un seul défaut par
enregistrement ; deux fautes visent chacune deux règles, d'où 12 929 couples (règle, enregistrement)).

| Règle | Faute | Vérité | Déjà signalés avant | VP | FP | FN | Précision | Rappel | F1 | Précision « naïve » |
|---|---|---|---|---|---|---|---|---|---|---|
| `COMP_CITY` | `null_out` | 2 585 | 4 | 2 585 | 0 | 0 | 1,000 | 1,000 | 1,000 | 0,998 |
| `UNIQ_ID` | `duplicate_rows` | 1 293 | 0 | 1 293 | 0 | 0 | 1,000 | 1,000 | 1,000 | 1,000 |
| `UNIQ_ROW` | `duplicate_rows` | 1 293 | 0 | 1 293 | 0 | 0 | 1,000 | 1,000 | 1,000 | 1,000 |
| `VAL_LAT` | `swap_coordinates` | 1 293 | 0 | 1 293 | 0 | 0 | 1,000 | 1,000 | 1,000 | 1,000 |
| `VAL_LNG` | `swap_coordinates` | 1 293 | 0 | 1 293 | 0 | 0 | 1,000 | 1,000 | 1,000 | 1,000 |
| `CONS_END_AFTER_START` | `break_order` | 1 293 | 0 | 1 293 | 0 | 0 | 1,000 | 1,000 | 1,000 | 1,000 |
| `VAL_HUMIDITY` | `out_of_range` | 1 293 | 0 | 1 293 | 0 | 0 | 1,000 | 1,000 | 1,000 | 1,000 |
| `CONF_ZIPCODE` | `corrupt_format` | 1 293 | 150 | 1 293 | 0 | 0 | 1,000 | 1,000 | 1,000 | **0,896** |
| `CONF_TEMPERATURE` | `corrupt_format` | 1 293 | 0 | 1 293 | 0 | 0 | 1,000 | 1,000 | 1,000 | 1,000 |

Les fautes de schéma (section 4.7) visent aussi une règle chacune, dans leur propre lot :

| Lot | Règle | Faute | Vérité | Déjà signalés avant | VP | FP | FN | Précision | Rappel | F1 | Précision « naïve » |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2022-09 | `COMP_VISIBILITY` | `drop_column` | 135 628 | 3 388 | 135 628 | 0 | 0 | 1,000 | 1,000 | 1,000 | **0,976** |
| 2022-11 | `CONF_DISTANCE` | `retype_column` | 130 959 | 0 | 130 959 | 0 | 0 | 1,000 | 1,000 | 1,000 | 1,000 |

Sur 2022-09, 3 388 enregistrements n'avaient déjà pas de visibilité : la suppression de la colonne ne
leur fait rien perdre. La vérité ne contient donc que les 135 628 qui avaient une valeur, et la
règle les retrouve exactement.

La colonne « précision naïve » compare tous les signalements du lot corrompu à la vérité, sans
retirer les défauts préexistants. Sur `CONF_ZIPCODE`, elle tombe à 0,896 : les 150 codes postaux déjà
mal formés dans les données réelles seraient comptés comme des erreurs de la règle. C'est exactement
la confusion que la soustraction évite.

### 4.3 Règles non visées : aucun faux positif

Sur les **283 combinaisons (règle, lot) non visées** — 49 règles × 6 lots corrompus, moins les 11
combinaisons visées — **aucun nouvel enregistrement n'est signalé**. Quelques vérifications que cela
implique :

- `corrupt_format` écrit « N/A » dans `temperature_f` : `CONF_TEMPERATURE` le voit, mais ni la règle
  de plage `VAL_TEMPERATURE` ni la règle de cohérence `wind_chill ≤ temperature` ne le comptent. C'est
  la séparation *absent / illisible / hors plage* de la partie 2 qui fonctionne : une valeur illisible
  n'est pas aussi « hors plage ».
- `swap_coordinates` déclenche `VAL_LAT` et `VAL_LNG` sur les mêmes 1 293 lignes, et rien d'autre.
- Le décalage de +15 °F de 2022-08 ne déclenche aucune règle — attendu, il vise un détecteur.

### 4.4 Ce que ces scores parfaits prouvent, et ce qu'ils ne prouvent pas

Précision et rappel valent 1 **par construction du banc d'essai** : l'injecteur ne modifie que des
enregistrements qui passent toutes les règles, et une seule faute touche chaque enregistrement
(`03`, §8.3). L'expérience établit donc que :

- chaque règle implémente exactement sa spécification, au niveau de l'enregistrement ;
- une faute ne « déborde » sur aucune autre règle ;
- les règles d'unicité, calculées par fenêtre et par empreinte de ligne, retrouvent exactement les
  copies injectées (aucune collision de l'empreinte 64 bits sur ce lot).

Elle **n'établit pas** que les règles détectent tous les défauts réels : une faute que personne n'a
pensé à injecter, ou une règle mal conçue mais correctement codée, échapperaient à ce banc d'essai.

### 4.5 Détecteurs : deux fautes, un succès et un échec

Les deux fautes qui ne visent aucune règle sont évaluées par le détecteur prévu, sur le lot
d'origine et sur le lot corrompu, toutes choses égales par ailleurs.

| Lot | Faute | Détecteur | Score d'origine | Score corrompu | Détecté |
|---|---|---|---|---|---|
| 2022-08 | `shift_distribution` : `temperature_f` + 15 °F | `distribution_drift`, PSI saisonnier | 0,012 (aucun) | **1,987 (critique)** | **oui** |
| 2022-08 | idem | `distribution_drift`, KS saisonnier | 0,040 (aucun) | **0,572 (critique)** | **oui** |
| 2022-07 | `drop_fraction` : −40 % des enregistrements | `volume`, z glissant | +0,10 (aucun) | **−1,96 (aucun)** | **non** |

**Le décalage de température est détecté avec une marge considérable** : le PSI saisonnier est
multiplié par 160 et dépasse le seuil critique (0,25) d'un facteur 8. La confiance est `high` : 2022-08
est comparé aux mois d'août 2016 à 2021.

**La perte de 40 % du volume n'est pas détectée**, et c'est le résultat le plus instructif de
l'expérience. Il ne s'agit pas d'un défaut de code — le calcul a été refait à la main et donne le même
z. Sur les 12 mois précédant 2022-07, le volume mensuel varie de 113 333 à 196 687 enregistrements :
médiane 138 023, MAD 18 431, soit **13,4 % de la médiane**. Le z-score robuste mesure l'écart en
unités de variabilité *habituelle* ; sur une série aussi irrégulière, il faut **une perte d'environ
70 %** pour atteindre le seuil d'avertissement (3,5). Le détecteur avait d'ailleurs vu juillet 2020
(z = −7,00), où la perte (−65 %) survenait sur une période bien plus régulière.

Ce résultat est reporté dans les limites de la partie 3 (`03`, §10, point 5), avec deux pistes : une
référence saisonnière pour le volume, ou un suivi du volume par `Source`, où une panne d'une source
ne serait pas noyée dans la variabilité des autres.

### 4.6 Nombre et taux d'anomalies sur les données réelles

Hors injection, sur les 87 lots réels (`exports/anomalies.csv`, toutes références confondues) :

| Détecteur | Évaluations notées | Avertissement ou critique | Taux | Alertes |
|---|---|---|---|---|
| `volume` | 73 | 12 | 16,4 % | 6 |
| `score_drop` | 73 | 5 | 6,8 % | 2 |
| `completeness_drift` | 7 268 | 443 | 6,1 % | 64 |
| `distribution_drift` | 6 006 | 2 534 | 42,2 % | 60 |
| `categorical_drift` | 5 313 | 1 121 | 21,1 % | 24 |
| `schema_drift` | 6 612 | 0 | 0,0 % | 0 |
| **Total** | **25 345** | **4 115** | **16,2 %** | **156** |

Le taux élevé de `distribution_drift` vient surtout des références fixe et glissante, qui mélangent les
saisons et ne lèvent pas d'alerte (`03`, §3.3). Le passage de 4 115 évaluations anormales à 156 alertes
est détaillé politique par politique dans `03`, §7.

### 4.7 Détecteur de schéma : trois fautes, trois détections

Les trois fautes de schéma (`03`, §8.2) sont chacune seules dans leur lot. Le détecteur
`schema_drift` est exécuté sur la copie corrompue **et** sur l'original propre des **six** lots
injectés, pas seulement des trois lots de schéma. Son unité est le triplet (lot, contrôle, colonne) ;
ses signalements sont joints à la vérité à ce niveau.

| Lot | Faute | Contrôle attendu | Signalé | Sévérité | Mesure |
|---|---|---|---|---|---|
| 2022-09 | `drop_column` `visibility_mi` | `missing_column` | **oui** | critique | colonne absente des fichiers du lot |
| 2022-10 | `add_column` `ingest_version` | `unexpected_column` | **oui** | avertissement | colonne hors contrat |
| 2022-11 | `retype_column` `distance_mi` | `type_changed` | **oui** | critique | 130 959 valeurs sur 130 959 illisibles |

| Périmètre | Vérité | Signalés | VP | FP | FN | Précision | Rappel |
|---|---|---|---|---|---|---|---|
| 6 lots corrompus | 3 | 3 | 3 | 0 | 0 | 1,000 | 1,000 |
| 6 lots propres | 0 | 0 | 0 | 0 | 0 | — | — |

Trois points méritent d'être soulignés :

- **Aucune fausse alerte sur le lot 2022-06**, qui contient pourtant 1 293 températures remplacées
  par « N/A » (`corrupt_format`, environ 1 % des valeurs présentes). La règle `CONF_TEMPERATURE` les
  compte une par une ; le détecteur de schéma n'y voit pas un changement de type, parce que le taux
  reste très loin du seuil de 50 %. Les deux niveaux de lecture — la valeur et la colonne — sont
  séparés comme prévu.
- **Une colonne supprimée est vue deux fois, et c'est voulu** : comme une colonne absente par
  `schema_drift`, et comme 135 628 valeurs manquantes par `COMP_VISIBILITY` (section 4.2). Le
  premier dit que la structure a changé, le second combien d'enregistrements en souffrent.
- **Un changement de type fait disparaître des défauts réels** : sur 2022-11, les 3 distances
  physiquement impossibles que signalait `VAL_DISTANCE` ne sont plus contrôlées une fois illisibles
  (`03`, §10, point 8). Sans détecteur de schéma, le compteur de cette règle aurait simplement
  baissé.

Comme pour les règles, ces scores parfaits sont attendus : chaque faute est franche (100 % des
valeurs) et isolée dans son lot. L'expérience établit que le détecteur voit les trois types de
changement et ne réagit à aucun des défauts de valeurs injectés ailleurs ; elle ne mesure pas sa
sensibilité à un changement de type partiel, que le seuil de 50 % rendrait invisible en dessous de
la moitié des valeurs.

## 5. Expérience B — Spark contre DuckDB

Le même catalogue `config/rules.yml`, évalué par deux moteurs, sur les mêmes données et la même
machine. Le moteur DuckDB (`src/rules/duckdb_engine.py`) **génère son SQL à partir du catalogue** ; il
n'est pas une réécriture manuelle des règles.

### 5.1 Condition de validité : des résultats identiques

Une comparaison de temps entre deux moteurs qui ne calculent pas la même chose ne vaut rien.
L'expérience vérifie donc, pour chaque règle, que les deux moteurs produisent **exactement** le même
nombre d'enregistrements évalués et en échec. C'est le cas pour **les 49 règles**, sur le lot et sur
le dataset complet (`counts_match_spark = True`).

Obtenir cette égalité a demandé deux traductions explicites, parce que les règles d'expression sont
écrites en SQL Spark :

- `CAST` devient `TRY_CAST` : Spark en mode non-ANSI renvoie `NULL` sur une conversion invalide,
  alors que le `CAST` de DuckDB lève une erreur. Sans cette traduction, une seule valeur illisible
  arrêterait l'évaluation — c'est la décision n° 2 de `CLAUDE.md`, transposée à DuckDB.
- `UNIX_TIMESTAMP(x)` devient `floor(epoch(x))`, pour garder la troncature à la seconde.

### 5.2 Résultats

Parallélisme 4 dans les deux cas (`local[4]` pour Spark, `threads = 4` pour DuckDB).

| Périmètre | Moteur | Temps médian (min–max) | Mémoire max | Débit | Démarrage |
|---|---|---|---|---|---|
| 1 lot (2022-06, 129 264 lignes) | Spark | 5,97 s (5,46–9,10) | 1 994 Mo | 21 641 lignes/s | 8,1 s |
| 1 lot | **DuckDB** | **1,03 s** (1,02–1,14) | **388 Mo** | 125 014 lignes/s | 0,1 s |
| Dataset complet (7,7 M lignes) | Spark | 77,4 s (76,7–90,0) | **5 541 Mo** | 99 872 lignes/s | 8,8 s |
| Dataset complet | **DuckDB** | **37,4 s** (35,4–40,9) | 7 974 Mo | 206 614 lignes/s | 0,1 s |

**Sur un lot**, DuckDB est **5,8 fois plus rapide** et utilise **5,1 fois moins de mémoire**. À cette
taille, Spark paie surtout son coût fixe (planification, JVM), comme dans l'expérience A ; il démarre
en plus en 8 s, contre 0,1 s.

**Sur le dataset complet**, DuckDB reste **2,1 fois plus rapide**, mais consomme **44 % de mémoire de
plus** que Spark. Ce renversement a été analysé avant d'être interprété.

### 5.3 Le renversement de la mémoire : une règle, pas un moteur

L'hypothèse était que la règle `UNIQ_ROW` (doublons d'enregistrements complets) en est responsable.
Les deux moteurs ne l'évaluent pas de la même façon :

- **Spark** calcule une **empreinte de 64 bits** par ligne et compte les empreintes répétées : 8 octets
  par ligne à regrouper ;
- **DuckDB** fait un `SELECT DISTINCT` **exact** sur les 46 colonnes : chaque ligne distincte est
  conservée entière dans une table de hachage.

Mesure de contrôle, DuckDB sur le dataset complet, une exécution :

| Catalogue | Temps | Mémoire max |
|---|---|---|
| 49 règles | 39,7 s | 7 981 Mo |
| 48 règles (sans `UNIQ_ROW`) | **21,5 s** | **837 Mo** |

**`UNIQ_ROW` représente à elle seule 7,1 Go et 18 s** de l'exécution DuckDB. Sans elle, DuckDB est
3,6 fois plus rapide que Spark et utilise 6,6 fois moins de mémoire. L'écart de mémoire mesure donc un
**choix d'algorithme** (exact contre empreinte), pas une propriété des moteurs : DuckDB pourrait
utiliser la même empreinte, et Spark ferait le même `DISTINCT` exact s'il le fallait. L'exactitude a
été conservée côté DuckDB pour servir de **référence** : l'égalité des compteurs prouve que
l'empreinte 64 bits de Spark n'a produit aucune collision sur 7,7 millions de lignes (probabilité
théorique ≈ 1,6 × 10⁻⁶).

(Mesure reproductible avec un catalogue sans `UNIQ_ROW` passé au worker :
`python -m experiments.worker '{"backend": "duckdb", "input": "/app/data/bronze/accidents", "threads": 4, "repeats": 1, "rules": "<catalogue>"}'`.)

### 5.4 Complexité du code

Lignes de code non vides, hors commentaires et docstrings, **du seul code d'évaluation** : le
chargement du catalogue et le calcul des scores sont communs aux deux moteurs et ne sont pas comptés.

| Moteur | Lignes | Ce qu'elles contiennent |
|---|---|---|
| Spark | 120 | conditions par type de règle, agrégation large, unicité par fenêtre, empreinte de ligne |
| DuckDB | 118 | génération SQL par type de règle, **traducteur SQL Spark → DuckDB**, lecture des résultats |

Les deux implémentations ont **la même taille**. La différence est ailleurs : le moteur DuckDB contient
un traducteur, parce que le catalogue est écrit dans le dialecte de Spark. Un catalogue écrit dans un
SQL neutre supprimerait ces lignes ; c'est le prix d'avoir un moteur principal et un second moteur
plutôt que deux moteurs égaux.

### 5.5 Ce que l'expérience change au choix d'architecture

Sur **une** machine et **2,9 Go** de données, DuckDB est plus rapide à toutes les échelles mesurées,
démarre instantanément et, à algorithme égal, consomme beaucoup moins de mémoire. Il serait le
meilleur choix pour ce dataset seul.

Spark reste le moteur principal pour les raisons données en partie 0 — distribution sur plusieurs
machines, lecture native de stockage distribué, modèle enseigné dans le cours — mais ce choix est
désormais **chiffré** : sur cette machine, il coûte un facteur 2 en temps sur le dataset complet et un
facteur 6 sur un micro-lot. C'est précisément le régime des micro-lots (partie 4) qui pénalise le plus
Spark, puisque son coût fixe y est payé 87 fois.

## 6. Synthèse

| Question | Réponse mesurée |
|---|---|
| Le coût fixe de Spark est-il visible ? | Oui : débit ×2,6 de 10 % à 100 % des données ; coût marginal ÷4 |
| Combien de cœurs utiliser ? | 4 (cœurs physiques) : accélération 1,71 ; 8 cœurs = même temps, +1,7 Go |
| Les règles voient-elles les fautes injectées ? | Toutes, exactement : P = R = F1 = 1 sur 11 règles, 0 faux positif sur 283 combinaisons non visées |
| Le détecteur de schéma voit-il les changements de structure ? | 3 sur 3 (P = R = 1), aucune fausse alerte sur 12 lots ; 0 écart sur les 87 lots réels |
| Les détecteurs voient-ils les fautes injectées ? | Dérive de température : oui, largement. Perte de 40 % du volume : **non** |
| Spark ou DuckDB ? | DuckDB 2 à 6 fois plus rapide ; la mémoire dépend de l'algorithme d'unicité, pas du moteur |
| Les mesures sont-elles fiables ? | Jusqu'à 19 % d'écart au sein d'une session, 58 % entre sessions sur ce portable : seuls les écarts > 20 % sont interprétés |
