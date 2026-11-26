# 09 — Preuve de concept : le même moteur de règles alimenté par Kafka

## 1. Objectif : une vérification, pas une architecture

La question posée est précise : **le moteur de règles dépend-il du transport ?** Si les mêmes
enregistrements, lus une fois depuis une partition Parquet du bronze et une fois depuis un topic
Kafka découpé en micro-lots, donnent exactement le même score de qualité, alors le moteur ne
dépend que des données, et la plateforme peut changer de mode d'alimentation sans toucher à la
mesure.

Le livrable est donc la commande `make stream-verify`, qui produit cette comparaison et échoue
au moindre écart. Le flux Kafka n'est que le moyen d'obtenir la seconde colonne du tableau.

## 2. Pourquoi une preuve de concept et pas un remplacement du pipeline par lots

- **Le jeu de données est historique.** US Accidents est un export figé 2016–2023, sans horodatage
  d'ingestion (`00`, décision 3). Le pipeline par lots rejoue l'historique mois par mois, ce qui
  correspond exactement à la nature des données. Un flux continu n'apporterait aucune information
  de plus et ajouterait un service (le broker) à faire tourner pour chaque expérience.
- **Les expériences A à D restent comparables** (`06`). Elles mesurent le temps et la mémoire du
  pipeline par lots ; ajouter un broker dans la boucle changerait ce qui est mesuré.
- **La décision d'architecture porte sur la frontière, pas sur le transport.** Ce que la preuve
  doit établir, c'est que la frontière entre « transport » et « mesure » est au bon endroit. Une
  fois cela démontré, passer au flux est une question d'exploitation, pas de conception.
- **Le pipeline principal ne dépend pas de Kafka.** `docker-compose.kafka.yml` est un fichier
  séparé, chargé seulement par les cibles `stream-*`. `make pipeline`, `make test` et `make verify`
  fonctionnent Kafka arrêté.

## 3. L'argument `foreachBatch`

Structured Streaming offre deux manières d'appliquer un traitement à un flux :

1. réécrire le traitement en opérateurs de flux (agrégations avec état, filigranes) ;
2. `foreachBatch` : Spark remet chaque micro-lot à une fonction Python sous la forme d'un
   **DataFrame statique ordinaire**.

La seconde est la seule compatible avec l'exigence « le moteur n'est ni copié, ni dupliqué, ni
doté d'un chemin de code spécifique au flux ». Dans `foreachBatch`, le micro-lot est un DataFrame
comme celui que le pipeline lit depuis Parquet : `src/streaming/consume.py` appelle
`rules.engine.evaluate_batch(df, catalogue, batch_id)`, **la même fonction, avec les mêmes
arguments**, que `pipeline.run_batches.process_batch`. Le moteur n'a pas été modifié ; un test
(`test_consumer_calls_the_engine_itself`) vérifie que le consommateur appelle bien l'objet
`rules.engine.evaluate_batch` lui-même, et non une copie.

Ce qui sépare le flux du lot tient donc dans deux petites couches, toutes deux en dehors du moteur :

- **Le codec** (`src/streaming/codec.py`) : une ligne du bronze devient un objet JSON, puis
  redevient une ligne avec le schéma du bronze. Toutes les colonnes restent des chaînes, octet pour
  octet (décision 1) ; `NULL` voyage comme `null` et le vide comme `""`, car présence et vacuité
  sont mesurées séparément (décision 5). Le décodage est en mode `FAILFAST` : un message corrompu
  arrête le flux au lieu de devenir silencieusement une ligne de `NULL`, que toutes les règles de
  complétude compteraient.
- **L'agrégation** (`src/streaming/verify.py`). Les **comptes** de chaque règle (évalués, en échec)
  s'additionnent d'un micro-lot à l'autre ; les **scores ne s'additionnent pas** (un rapport de
  sommes n'est pas une somme de rapports). La vérification somme donc les comptes, puis recalcule
  le score avec `rules.engine.conformity_rate` et `rules.engine.score_rates`, les fonctions mêmes
  qu'utilise `compute_scores`, dans le même ordre de sommation. Moyenner les scores des micro-lots
  serait faux : le test `test_stream_equals_batch_when_split_in_three_microbatches` vérifie que les
  scores de micro-lots diffèrent bien du score du mois.

## 4. Mise en œuvre

| Élément | Choix | Raison |
|---|---|---|
| Broker | `apache/kafka:4.4.0`, un seul nœud en mode KRaft, sans ZooKeeper | Le minimum qui reste un vrai Kafka |
| Réseau | écouteur interne `kafka:9092`, rien n'est publié sur l'hôte | Le fichier Kafka est fusionné avec le fichier principal : même projet compose, même réseau |
| Topic | `accidents.raw`, 1 partition, créé au démarrage par `kafka-init` ; auto-création désactivée | Une faute de frappe dans un nom de topic doit échouer, pas créer un second topic |
| Connecteur Spark | `spark-sql-kafka-0-10` installé **à la construction de l'image** dans `pyspark/jars/` | Voir ci-dessous |
| Producteur | `src/streaming/produce.py`, pyarrow + `kafka-python==3.0.13`, `acks=all`, une requête en vol par connexion | Le producteur représente une source externe : pas de Spark. Une seule requête en vol : un envoi réessayé ne peut pas doubler le suivant |
| Consommateur | `src/streaming/consume.py`, `readStream.format("kafka")` → `foreachBatch` | Section 3 |
| Point de reprise | `results/streaming/_checkpoint/` | Supprimé par `make stream-down` : la démonstration est rejouable |

**Le connecteur n'est jamais résolu à l'exécution.** Le projet a déjà échoué une fois avec
`basedir must be absolute: ?/.ivy2` : `--packages` déclenche une résolution Ivy à l'exécution, qui
a besoin d'un répertoire personnel que l'utilisateur du conteneur n'a pas. Le `Dockerfile` exécute
donc `scripts/install_spark_kafka.py` **pendant la construction** : le résolveur de Spark lui-même
récupère `spark-sql-kafka-0-10_2.13:4.3.0` et ses dépendances transitives dans un répertoire Ivy
jetable. Les versions sont donc exactement celles que déclare cette version de Spark, pas des
versions devinées. Seuls les artefacts que Spark ne fournit pas déjà sont copiés dans
`pyspark/jars/` : copier une seconde version de `lz4` ou de `zstd` mettrait deux versions sur le
classpath. À l'exécution, le connecteur est sur le classpath par défaut : pas de `--packages`, pas
d'Ivy, pas de réseau. `tests/test_kafka_connector.py` le vérifie dans une JVM neuve, en donnant
à Spark un répertoire Ivy qui ne doit jamais être créé.

**Idempotence des métriques.** Chaque micro-lot écrit `epoch-NNNNNN.json`, nommé par l'identifiant
d'époque et écrit de façon atomique. Si Spark rejoue une époque après une panne, il réécrit le même
fichier au lieu d'en ajouter un second : l'agrégation ne compte pas deux fois un micro-lot rejoué.

## 5. La vérification : `make stream-verify`

En un seul processus et une seule session Spark :

1. **Lot** : `run_pipeline` sur 2020-07, écrit dans `results/streaming/verify/batch_reference/`
   (`exports/` n'est jamais touché) ;
2. **Production** : l'offset de fin du topic est relevé, puis la même partition du bronze est
   publiée ;
3. **Flux** : lecture à partir de cet offset en mode `availableNow` (tout ce qui est disponible,
   par tranches de `maxOffsetsPerTrigger = 5000`, puis arrêt), `foreachBatch` → moteur ;
4. **Comparaison**, affichée côte à côte et écrite dans `results/streaming/verify/comparison.csv`.

Contrôles, tous bloquants (code de sortie 1 au moindre écart) :

| Contrôle | Critère |
|---|---|
| Nombre de lignes | égalité exacte |
| `failed_count` de chacune des 49 règles | égalité exacte (et `evaluated_count` aussi) |
| Score global | écart ≤ 1e-9 ; et le score stocké (arrondi à 6 décimales dans `batch_metrics.csv`) doit être l'arrondi du score du flux |
| Offsets Kafka | chaque offset de `[début, fin)` consommé **exactement une fois** : ni trou, ni chevauchement, ni doublon dans un micro-lot |
| Nombre de micro-lots | au moins 2 |

Deux de ces contrôles vont au-delà de ce qui était demandé, et ils sont nécessaires :

- **Les offsets.** L'égalité du nombre de lignes ne suffit pas : une ligne perdue et une ligne
  lue deux fois se compensent. Le contrôle des offsets exclut ce cas.
- **Au moins deux micro-lots.** Avec un seul micro-lot, le flux appliquerait le moteur à exactement
  le même DataFrame que le lot : l'égalité serait vraie par construction et ne prouverait rien.
  2020-07 compte 35 229 lignes : avec 5 000 enregistrements par micro-lot, le mois est découpé en
  8 micro-lots.

**Pourquoi 2020-07.** C'est le mois de la panne de Source1 (`03`, section 7) : un score très
éloigné
de la norme, avec beaucoup de défauts. Un mois propre rendrait l'égalité facile : presque tous les
comptes d'échec y valent 0.

**Pourquoi l'égalité du score est exacte, et pas seulement à 1e-9 près.** Si les comptes sont
égaux, les taux de conformité sont calculés par la même fonction à partir des mêmes entiers, puis
sommés dans le même ordre : le flottant obtenu est identique bit à bit. La tolérance de 1e-9 n'est
qu'un garde-fou ; un écart non nul signalerait une différence de calcul, pas un arrondi.

### Résultat sur 2020-07

Sortie de `make stream-verify` (extrait ; le tableau complet liste les 49 règles et se trouve dans
`results/streaming/verify/comparison.csv`) :

```
check                                    batch             stream  result
---------------------------  -----------------  -----------------  ------
rows                                    35,229             35,229  OK      exact
global_score                 0.978676652715064  0.978676652715064  OK      |diff| = 0.0e+00 (tolerance 1e-09)
global_score (stored, 6 dp)           0.978677           0.978677  OK      batch_metrics.csv vs stream rounded
micro-batches                      1 partition                  8  OK      >= 2, or the comparison is trivially true
kafka offsets                                        exactly once  OK      every offset once, no gap

rule                     batch  stream  result
----------------------  ------  ------  ------
COMP_ZIPCODE                 6       6  OK
COMP_TIMEZONE               26      26  OK
COMP_WEATHER             1,444   1,444  OK
COMP_END_LAT            35,040  35,040  OK
COMP_PRECIPITATION       2,170   2,170  OK
UNIQ_ID †                    0       0  OK      † not additive across micro-batches
VAL_TEMPERATURE              3       3  OK
VAL_DISTANCE                 3       3  OK
CONS_DURATION                7       7  OK
...                                              (49 règles, toutes OK)

VERDICT: IDENTICAL — the engine is transport-agnostic on this month
```

- **Les 35 229 lignes** ont été lues en **8 micro-lots** (7 × 5 000 + 229), offsets 0 à 35 228,
  chacun consommé exactement une fois.
- **Le score global est identique au bit près** (écart 0,0), comme attendu (ci-dessus) : les 49
  comptes d'échec sont égaux, dont les 35 040 coordonnées de fin manquantes de la panne de Source1.
- **Les scores des micro-lots varient de 0,9780 à 0,9922**, alors que le mois vaut 0,978677. La
  moyenne de ces huit scores ne redonne pas le score du mois : c'est la raison pour laquelle la
  vérification additionne les comptes et recalcule le score, au lieu de moyenner des scores.
- **La vérification est rejouable** sans redémarrer Kafka. Une seconde exécution, avec le topic
  contenant déjà une copie du mois, part de l'offset de fin relevé avant de publier (35 229) et
  aboutit au même verdict.
- **Durée** : environ 40 s pour le flux (de 3 à 8 s par micro-lot) sur la machine de développement.
  Ce chiffre est indicatif ; la PoC ne mesure pas la performance (section 6, point 4).

## 6. Ce que la vérification prouve, et ce qu'elle ne prouve pas

**Elle prouve :**

- que le moteur produit, sur un flux Kafka découpé en micro-lots, **exactement** les mêmes comptes
  par règle et le même score global que sur la partition Parquet, pour les 49 règles et sur un mois
  réel chargé en défauts ;
- que le transport (sérialisation JSON, Kafka, désérialisation) ne modifie aucune valeur d'une
  manière que les règles verraient, y compris la distinction entre valeur absente et valeur vide ;
- que, dans cette exécution, chaque enregistrement a été traité exactement une fois.

**Elle ne prouve pas :**

1. **L'exactement-une-fois en cas de panne.** La vérification s'exécute sans incident. Le point de
   reprise et le nommage des fichiers par époque sont conçus pour qu'une époque rejouée remplace son
   propre résultat, et un test unitaire vérifie ce remplacement. Mais aucune panne n'est
   provoquée (arrêt du broker, arrêt du driver au milieu d'un micro-lot). Il faudrait une
   expérience d'injection de pannes dédiée pour l'établir.
2. **Le comportement avec un topic à plusieurs partitions.** Le topic a une seule partition, et la
   vérification refuse de s'exécuter s'il en a plusieurs. Avec plusieurs partitions, l'ordre n'est
   garanti qu'à l'intérieur d'une partition, le contrôle des offsets devrait porter sur chaque
   partition, et le découpage en micro-lots dépendrait de la répartition des clés.
3. **L'unicité à travers les micro-lots.** Les règles `UNIQ_ID` et `UNIQ_ROW` (marquées † dans le
   tableau) ne sont pas additives : un doublon dont les deux copies tombent dans deux micro-lots
   différents n'est vu par aucun des deux. Sur 2020-07 il n'y a aucun doublon (le profilage en
   compte 0 sur l'ensemble du jeu), donc l'égalité tient, mais ce n'est pas une preuve
   d'indépendance au transport pour ces deux règles. Le test
   `test_duplicate_split_across_microbatches_is_reported_not_hidden` montre que, dans ce cas, la
   vérification **échoue** sur ces deux règles au lieu de masquer l'écart. En production, il
   faudrait un état entre micro-lots (`dropDuplicatesWithinWatermark`, ou une table des identifiants
   déjà vus).
4. **La tenue en charge.** Le producteur publie un mois puis s'arrête. Rien n'est mesuré sur la
   latence, le débit soutenu ou la contre-pression. Le producteur est d'ailleurs volontairement
   lent : avec une seule requête en vol par connexion, pour que l'ordre des offsets suive celui des
   lignes, il plafonne vers 1 800 lignes/s sur la machine de développement (35 229 lignes en
   environ 19 s). `--rate` est donc un plafond, pas une garantie : `--rate 6000` a donné
   1 753 lignes/s.
5. **Les autres sorties du pipeline.** Seules les règles et le score sont comparés ;
   `attribute_completeness` et `records_affected` ne le sont pas. `records_affected` (enregistrements
   en échec sur au moins une règle d'une dimension) n'est d'ailleurs pas additif non plus pour les
   règles d'unicité, pour la même raison qu'au point 3.

## 6 bis. Reproduire

```bash
make stream-verify     # démarre Kafka si besoin, puis lot vs flux sur 2020-07
make stream-down       # supprime le broker (donc le topic) et les points de reprise
```

Démonstration manuelle, dans deux terminaux :

```bash
make stream-up
make stream-produce ARGS="--rate 500"         # publie 2020-07 à 500 lignes/s au plus
make stream-consume ARGS="--max-batches 5"    # note chaque micro-lot à mesure qu'il arrive
make stream-down
```

Contrôle hors ligne du connecteur (aucun réseau dans le conteneur) :

```bash
docker run --rm --network none --hostname localhost -v "$PWD":/app -w /app dq-observability:latest \
    pytest -q -p no:cacheprovider tests/test_kafka_connector.py
```
