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

Quatre éléments ont été ajoutés au-delà du sujet :

| Ajout | Ce qu'il apporte | Où |
|---|---|---|
| **Notification des incidents** | transport enfichable (`dryrun`, `webhook`, `email`), déduplication par `(incident, lot, transport)`, digest HTML français | `03`, §7.1 |
| **PoC streaming Kafka** | vérifie que le moteur de règles est indifférent au transport : score identique au dernier chiffre | `09_streaming_poc.md` |
| **Explorateur de pipeline** | page générée depuis les exports, déterministe, contrôlée octet à octet par `make verify` | `10_pipeline_explorer.md` |
| **Vérification automatisée** | `scripts/verify.py` : 22 contrôles qui relisent les artefacts produits et les confrontent entre eux | `scripts/verify.py` |

Le sujet insiste : « l'objectif n'est pas simplement de développer un pipeline de traitement de
données, mais de concevoir une véritable solution de surveillance ». Quatre éléments distinguent la
plateforme d'un simple pipeline :

- elle **mesure sa propre efficacité** contre des défauts injectés dont elle connaît la position
  exacte, au lieu de supposer que ses règles fonctionnent ;
- elle **explique** une variation de score en désignant la règle et la colonne responsables, au lieu
  d'afficher un chiffre ;
- elle **regroupe** les signaux corrélés en incidents, au lieu d'empiler des alertes indépendantes ;
- elle **se contrôle elle-même** : 292 tests sur des défauts connus, et 22 contrôles qui relisent ce
  qu'elle a produit.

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

Trois constats supplémentaires portent sur la plateforme elle-même, et non sur les données. Ils sont
apparus tardivement, en lisant des sorties réelles plutôt qu'en relisant du code.

6. **Une alerte qui ne peut pas se refermer.** Celle de `precipitation_in` est ouverte depuis
   85 lots consécutifs, parce que sa référence fixe (28,51 %) est la moyenne de deux régimes
   incompatibles et ne décrit aucune période réellement observée (`03`, §10.10).
7. **Un défaut persistant érode sa propre détectabilité.** Sur `end_lat`, la même valeur observée —
   exactement 0 — obtient z = −5,46 puis z = −3,51 à deux lots d'intervalle, parce que la fenêtre
   glissante absorbe l'anomalie qu'elle sert à juger (`03`, §3.4).
8. **La portée d'une règle décide de son indépendance au transport.** La vérification streaming
   prouve que 47 règles sur 49 donnent le même résultat en lot et en flux, et prouve que les deux
   autres **ne peuvent pas** le donner : la portée de `UNIQ_ID` et `UNIQ_ROW` est l'ensemble, pas la
   ligne (`06`, §6.5).

## 3. Ce qui a bien fonctionné

**La validation par confrontation aux données.** Deux lacunes réelles du catalogue ont été trouvées
en exécutant la plateforme sur deux lots éloignés dans le temps, jamais en relisant le code :

- le catalogue initial ne couvrait pas les quatre colonnes les plus incomplètes du dataset, si bien
  que deux lots séparés de cinq ans obtenaient des scores distants de 0,0000624 alors que la
  complétude d'une colonne passait de 90 % à 3,5 % d'absence ;
- un taux de conformité de 1,0 pouvait masquer une règle n'évaluant que 0,73 % du lot
  (`CONS_WIND_CHILL`, lot 2017-08), ce qui a conduit à introduire la **couverture** comme mesure de
  premier plan.

**Les tests à défauts connus.** Chaque module est testé sur des données dont les défauts sont
comptés à l'avance, ce qui permet d'affirmer des nombres exacts plutôt que l'absence d'erreur.

**Le choix des références, tranché par la mesure.** Référence globale disqualifiée (elle rate le
creux de juillet 2020), fenêtre glissante retenue pour le volume, référence saisonnière
indispensable pour la dérive numérique (PSI de la température : 1,0 → 0,048).

**Les sorties confrontées à une prédiction écrite à l'avance.** C'est la méthode qui a produit les
huit constats de la section 2. Aucun n'a été trouvé en relisant du code.

## 4. Limites

### 4.1 Limites liées aux données

- **Pas de date d'ingestion.** Les micro-lots sont construits sur le temps d'événement. Un vrai flux
  distinguerait date d'événement et date d'arrivée, et la différence entre les deux est elle-même un
  indicateur de qualité que ce dataset ne permet pas de calculer.
- **Un dataset statique.** L'« arrivée progressive » est une simulation : les 87 lots existent déjà.
  Le PoC streaming (`09`) rejoue un mois par Kafka, mais la source reste le même fichier.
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

- **Les mesures de temps sont valables à l'intérieur d'une session, pas entre sessions.** La même
  configuration mesurée cinq fois dans la journée s'étend sur **19 %** au sein d'une session et
  **58 %** d'une session à l'autre (`06`, §1.3). Sur un couple de mesures, le rapport observé était
  de **1,47 et constant entre tailles de données** — signature d'un changement d'état du processeur
  (portable à faible enveloppe thermique) et non d'un effet de cache ou de concurrence, deux
  hypothèses testées et écartées avant celle-ci. Les résultats sont donc présentés en **rapports** et
  non en valeurs absolues, et un écart inférieur à 20 % n'est pas interprété.
- **`peak_rss_mb` est un maximum cumulé** : la JVM ne restitue pas la mémoire. Chaque configuration
  s'exécute dans un processus séparé pour que la mesure ait un sens.
- **Un seul nœud.** Les résultats ne disent rien du comportement sur un vrai cluster.

### 4.4 Limites structurelles

Quatre frontières de conception, toutes constatées sur données réelles et toutes documentées à
l'endroit où elles se manifestent.

1. **La dérive de schéma est détectée, pas absorbée.** Le pipeline signale l'apparition, la
   disparition ou le changement de type d'une colonne, mais ne s'y adapte pas : une colonne supprimée
   ferait échouer le moteur de règles au lot suivant. C'est le comportement souhaitable pour un
   contrat de données, qui doit être renégocié explicitement, mais c'est une frontière et non une
   fonctionnalité.
2. **Le regroupement en incidents est temporel, pas causal.** Il réunit ce qui survient ensemble, pas
   ce qui porte sur la même entité : `end_lat` apparaît ainsi dans trois des douze incidents
   critiques ouverts, pour un seul changement sous-jacent (`03`, §10.11).
3. **Le système ne contrôle pas la qualité de ses propres références.** Une référence fixe bimodale
   produit une alerte incapable de se refermer ; une référence glissante absorbe le défaut qu'elle
   mesure. Les deux sont mesurés (`03`, §3.4 et §10.10), aucun n'est détecté automatiquement.
4. **Le seuil est symétrique**, donc une amélioration non annoncée est signalée comme une
   dégradation. C'est défendable pour un système de *qualité*, mais la restitution ne distingue pas
   les deux directions (`03`, §10.12).

Ces quatre limites partagent une origine commune : le système mesure correctement ce qu'on lui a
demandé de mesurer, et ne sait pas reconnaître quand la question posée est mal cadrée. C'est, en
substance, la limite de toute approche déclarative — et c'est aussi ce qui la rend auditable.

## 5. Comparaison avec les outils existants

La question se pose : pourquoi ne pas avoir utilisé **Great Expectations**, **Soda** ou **Deequ** ?

| | Great Expectations / Soda | Cette plateforme |
|---|---|---|
| Déclaration des règles | suites d'*expectations* (Python ou YAML) | catalogue YAML, 8 types de règles |
| Exécution | moteur propre, connecteurs multiples | Spark, deux jobs par lot quel que soit le nombre de règles |
| Documentation générée | *Data Docs*, HTML automatique | explorateur généré depuis les exports, contrôlé octet à octet |
| Dérive de distribution | partielle, via extensions | PSI, KS, Jensen-Shannon, trois types de référence |
| Score agrégé | absent nativement | pondéré par sévérité et par dimension |
| Explicabilité d'une variation | absente | décomposition par règle et par colonne |
| Alertes, incidents | via l'orchestrateur | déduplication, hystérésis, regroupement, notification multi-transport |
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

| Besoin | Solution | État |
|---|---|---|
| Stockage distribué | HDFS ou stockage objet (S3) | Non fait : une seule machine, Spark lit par URI, seul le chemin changerait |
| Ingestion continue | Kafka + Spark Structured Streaming | **Prouvé en PoC** (`09`) : le moteur est inchangé, le score est identique. Reste à faire : exactly-once sous panne, topic multi-partitions, source réellement continue |
| Diffusion des alertes | webhook ou courriel | **Fait** (`03`, §7.1) : transport enfichable, mode à blanc par défaut |
| Orchestration | Airflow ou Dagster | Non fait : `Makefile` suffisant pour 87 lots ; Airflow serait disproportionné |
| Stockage des métriques | PostgreSQL ou un entrepôt | Non fait : les CSV sont lus directement par Power BI, sans dépendance supplémentaire |
| Référence de dérive | fenêtre figée, réévaluée périodiquement | Non fait : la référence actuelle inclut les lots évalués |
| Format de table | Delta Lake ou Iceberg | Non fait : apporterait le versionnement et le *time travel* des métriques |

Le coût fixe mesuré de **3,46 s par lot** (`04` §5.1) est lui-même un enseignement pour la mise à
l'échelle : en micro-lots, la taille du lot compte autant que le volume total. Un flux temps réel
découpé en lots d'une minute paierait ce coût 1 440 fois par jour, ce qui plaiderait pour un
traitement en continu plutôt que par micro-lots — ce que le PoC de la partie 9 commence à explorer,
puisque ses 8 micro-lots traitent un mois en une seule session Spark.

## 7. Pistes d'amélioration

Par valeur décroissante au regard de l'effort. Les deux premières découlent directement des limites
structurelles de la section 4.4.

1. **Un second axe de regroupement des incidents, par colonne**, pour fusionner les trois incidents
   qui portent sur `end_lat`. Le regroupement temporel resterait, le regroupement par entité s'y
   ajouterait.
2. **Une sévérité orientée** : même seuil de détection, deux canaux — la dégradation en alerte,
   l'amélioration en information.
3. **Détecter qu'une référence fixe est bimodale** et refuser de l'utiliser, ou la segmenter par
   régime. C'est la seule correction qui refermerait l'alerte de `precipitation_in`.
4. **Mise en quarantaine** des enregistrements rejetés, plutôt qu'un simple comptage.
5. **Suivi du volume par `Source`**, où une panne d'une source ne serait plus noyée dans la
   variabilité des autres — la piste issue de l'angle mort mesuré en `06`, §4.5.
6. **Seuils appris** plutôt que conventionnels : l'expérience D fournit déjà les éléments qui
   permettraient de les calibrer, à condition d'injecter davantage de fautes.
7. **Lignage des données** : relier une métrique au lot et à la version de code qui l'ont produite.
8. **Compléter le PoC streaming** : exactly-once sous panne, topic multi-partitions, et une
   stratégie pour les deux règles à portée d'ensemble — fenêtre glissante avec état, ou évaluation
   différée en fin de lot logique.
9. **Comparaison exécutée** avec Great Expectations, au-delà de l'analyse de la section 5.