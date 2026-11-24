# 07 — Conclusion et limites

## 1. Bilan par rapport au sujet

| Partie demandée | Réalisé | Où |
|---|---|---|
| 1 — Data Profiling | Volumétrie, types, taux d'absence, doublons, distributions, valeurs aberrantes, le tout sur 7 728 394 enregistrements | `01_profiling.md` |
| 2 — Data Quality Rules | **49 règles déclaratives** couvrant les 5 dimensions, chacune produisant nombre d'erreurs, taux de conformité, couverture et enregistrements concernés | `02_quality_rules.md` |
| 3 — Anomaly Detection & Data Drift | 5 détecteurs, 3 types de référence, alertes dédupliquées et regroupées en incidents, injection de fautes pour la vérité terrain | `03_anomaly_and_drift.md` |
| 4 — Big Data Processing | 87 micro-lots mensuels, traitement Spark, calcul périodique des indicateurs, étude de l'impact du volume | `04_big_data_processing.md` |
| 5 — Monitoring Dashboard | Tableau de bord Power BI, les 6 visuels exigés plus une page d'explicabilité | `05_dashboard.md` |
| Expérimentations | Temps d'exécution, performances selon le volume, taux d'anomalies, efficacité des règles mesurée contre une vérité terrain | `06_experiments.md` |

Le sujet insiste : « l'objectif n'est pas simplement de développer un pipeline de traitement de
données, mais de concevoir une véritable solution de surveillance ». Trois éléments distinguent la
plateforme d'un simple pipeline :

- elle **mesure sa propre efficacité** contre des défauts injectés dont elle connaît la position
  exacte, au lieu de supposer que ses règles fonctionnent ;
- elle **explique** une variation de score en désignant la règle et la colonne responsables, au lieu
  d'afficher un chiffre ;
- elle **regroupe** les signaux corrélés en incidents, au lieu d'empiler des alertes indépendantes.

## 2. Ce que la plateforme a trouvé dans les données

Tous ces constats sont des sorties de la plateforme, pas des hypothèses de départ.

1. **Aucun doublon, aucune valeur illisible** sur 7,7 millions d'enregistrements. Les dimensions
   *Unicité* et *Conformité* valent 1,0 sur les données réelles.
2. **548 valeurs physiquement impossibles** : −89 °F et 207 °F, 0 et 58,63 inHg, 1087 mph, 140 mi.
   Invisibles dans n'importe quel mois pris isolément, elles n'apparaissent qu'à l'échelle du dataset.
3. **Une panne de Source1 en juillet–août 2020** : le volume chute de 100 471 à 35 229
   enregistrements, Source1 passant de 65 266 à 189. Trois détecteurs convergent sur l'incident ;
   c'est l'attribution du score par règle qui en a désigné la cause (`02`, §5.4).
4. **Quatre régimes de qualité successifs**, séparés par des sauts et non par des pentes : score
   moyen 0,9691 (2016–2019), puis 0,9871, 0,9934, et 0,9981 à partir de fin 2022.
5. **Une complétude très instable dans le temps** : `precipitation_in` est absente à 90,0 % en juin
   2017 et à 3,5 % en juin 2022.

## 3. Ce qui a bien fonctionné

**La validation par confrontation aux données.** Deux lacunes réelles du catalogue ont été trouvées
en exécutant la plateforme sur deux lots éloignés dans le temps, jamais en relisant le code :

- le catalogue initial ne couvrait pas les quatre colonnes les plus incomplètes du dataset, si bien
  que deux lots séparés de cinq ans obtenaient des scores distants de 0,0000624 alors que la
  complétude d'une colonne passait de 90 % à 3,5 % d'absence ;
- un taux de conformité de 1,0 pouvait masquer une règle n'évaluant que 0,8 % du lot, ce qui a
  conduit à introduire la **couverture** comme mesure de premier plan.

**Les tests à défauts connus.** Chaque module est testé sur des données dont les défauts sont
comptés à l'avance, ce qui permet d'affirmer des nombres exacts plutôt que l'absence d'erreur.

**Le choix des références, tranché par la mesure.** Référence globale disqualifiée (elle rate le
creux de juillet 2020), fenêtre glissante retenue pour le volume, référence saisonnière
indispensable pour la dérive numérique (PSI de la température : 1,0 → 0,048).

## 4. Limites

### 4.1 Limites liées aux données

- **Pas de date d'ingestion.** Les micro-lots sont construits sur le temps d'événement. Un vrai flux
  distinguerait date d'événement et date d'arrivée, et la différence entre les deux est elle-même un
  indicateur de qualité que ce dataset ne permet pas de calculer.
- **Un dataset statique.** L'« arrivée progressive » est une simulation : les 87 lots existent déjà.
- **Un schéma figé.** Les 87 lots proviennent du même fichier Parquet. La détection de dérive de
  schéma ne peut être démontrée que par injection.
- **Des données trop propres pour certaines dimensions.** Unicité et conformité ne peuvent pas être
  évaluées sur les données réelles, d'où l'injection de fautes.

### 4.2 Limites méthodologiques

- **Les poids du score sont un arbitrage, pas une vérité.** Rien ne valide empiriquement qu'un défaut
  de complétude vaille 0,30 et un défaut de conformité 0,15.
- **La référence saisonnière exige des années d'historique.** Toute l'année 2016 est inexploitable,
  et 2017 ne dispose que d'une année de comparaison. Une méthode qui réclame sept ans de données est
  inapplicable à un flux récent.
- **La référence fixe inclut les lots qu'elle évalue**, puisqu'elle est calculée sur le dataset
  entier. En production, elle serait figée sur une fenêtre de référence.
- **Le banc d'essai porte sur des enregistrements sains.** Pour que la vérité terrain reste propre,
  les fautes ne sont injectées que dans des enregistrements passant toutes les règles — soit 76 % du
  lot 2022-06. Ce n'est pas un échantillon représentatif.
- **La statistique KS est calculée sur des classes de déciles**, donc minorée.

### 4.3 Limites de mesure

- **Les mesures de temps sont valables à l'intérieur d'une session, pas entre sessions.** Une même
  configuration a été chronométrée à 12,1 s puis 17,8 s sur la même machine, un facteur **1,47**
  constant entre tailles de données — signature d'un changement d'état du processeur (machine
  portable à faible enveloppe thermique) et non d'un effet de cache ou de concurrence. Les résultats
  sont donc présentés en **rapports** et non en valeurs absolues.
- **`peak_rss_mb` est un maximum cumulé** : la JVM ne restitue pas la mémoire. Chaque configuration
  s'exécute dans un processus séparé pour que la mesure ait un sens.
- **Un seul nœud.** Les résultats ne disent rien du comportement sur un vrai cluster.

## 5. Comparaison avec les outils existants

La question se pose : pourquoi ne pas avoir utilisé **Great Expectations**, **Soda** ou **Deequ** ?

| | Great Expectations / Soda | Cette plateforme |
|---|---|---|
| Déclaration des règles | suites d'*expectations* (Python ou YAML) | catalogue YAML, 8 types de règles |
| Exécution | moteur propre, connecteurs multiples | Spark, deux jobs par lot quel que soit le nombre de règles |
| Documentation générée | *Data Docs*, HTML automatique | aucune — remplacée par le tableau de bord |
| Dérive de distribution | partielle, via extensions | PSI, KS, Jensen-Shannon, trois types de référence |
| Score agrégé | absent nativement | pondéré par sévérité et par dimension |
| Explicabilité d'une variation | absente | décomposition par règle et par colonne |
| Alertes, incidents | via l'orchestrateur | déduplication, hystérésis, regroupement en incidents |
| Mesure de sa propre efficacité | absente | injection de fautes et précision/rappel par règle |

**Ce qu'un outil établi ferait mieux** : l'écosystème, les connecteurs, les *Data Docs*, la
robustesse éprouvée, et le fait de ne pas avoir à écrire le moteur. Pour un contexte professionnel,
partir de Great Expectations serait le choix raisonnable.

**Ce que ce projet apporte** : l'intégration dans une même boucle des règles, de la dérive, du
scoring, des alertes et de la mesure de performance. Great Expectations valide un jeu de données ;
cette plateforme **surveille une série temporelle de lots** et répond à « qu'est-ce qui a changé, et
pourquoi » — ce que le sujet demande explicitement et qu'aucun de ces outils ne fournit
immédiatement.

## 6. Passage à l'échelle

Ce qui changerait avec un volume de production, par ordre de priorité :

| Besoin | Solution | Pourquoi ce n'est pas fait ici |
|---|---|---|
| Stockage distribué | HDFS ou stockage objet (S3) | Une seule machine : Spark lit par URI, seul le chemin changerait |
| Ingestion continue | Kafka + Spark Structured Streaming | Le dataset est statique ; les micro-lots simulent l'arrivée |
| Orchestration | Airflow ou Dagster | `Makefile` suffisant pour 87 lots ; Airflow serait disproportionné |
| Stockage des métriques | PostgreSQL ou un entrepôt | Les CSV sont lus directement par Power BI, sans dépendance supplémentaire |
| Référence de dérive | fenêtre figée, réévaluée périodiquement | La référence actuelle inclut les lots évalués |
| Format de table | Delta Lake ou Iceberg | Apporterait le versionnement et le *time travel* des métriques |

Le coût fixe mesuré de **3,46 s par lot** (`04` §5.1) est lui-même un enseignement pour la mise à
l'échelle : en micro-lots, la taille du lot compte autant que le volume total. Un flux temps réel
découpé en lots d'une minute paierait ce coût 1 440 fois par jour, ce qui plaiderait pour un
traitement en continu plutôt que par micro-lots.

## 7. Pistes d'amélioration

Par valeur décroissante au regard de l'effort :

1. **Détection de dérive de schéma** sur un flux réel, avec un contrat de données versionné.
2. **Mise en quarantaine** des enregistrements rejetés, plutôt qu'un simple comptage.
3. **Diffusion des alertes** vers Slack, Telegram ou courriel, avec un niveau d'escalade.
4. **Seuils appris** plutôt que conventionnels : l'expérience D fournit déjà les courbes
   précision/rappel qui permettraient de les calibrer automatiquement.
5. **Lignage des données** : relier une métrique au lot et à la version de code qui l'ont produite.
6. **Comparaison exécutée** avec Great Expectations, au-delà de l'analyse de la section 5.