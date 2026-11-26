# 03 — Partie 3 : Détection d'anomalies et dérive des données

## 1. Ce qui doit être détecté

Le sujet demande quatre familles de détection. Chacune est confiée à un détecteur distinct, parce
qu'aucune méthode unique ne les couvre — la section 3 le démontre sur les données réelles.

| Besoin du sujet | Détecteur | Méthode |
|---|---|---|
| Variations inhabituelles du nombre d'enregistrements | `volume` | z-score robuste, fenêtre glissante 12 mois |
| Changements importants dans la distribution des variables | `distribution_drift` (numérique), `categorical_drift` (catégoriel) | PSI + KS ; distance de Jensen-Shannon |
| Valeurs numériques anormales | règles de validité (partie 2) + `completeness_drift` | bornes physiques ; dérive du taux d'absence |
| Changements inattendus au cours du temps | `score_drop`, `completeness_drift` | z-score robuste sur le score et sur les taux d'absence |
| Changements de structure des données | `schema_drift` | colonnes du lot et taux de conversion comparés au contrat `config/schema.yml` (§5 bis) |

## 2. Le z-score robuste

Les détecteurs de volume et de score utilisent la même statistique :

```
z = 0,6745 × (x − médiane) / MAD        avec MAD = médiane(|xᵢ − médiane|)
```

**Pourquoi la médiane et le MAD plutôt que la moyenne et l'écart type ?** Parce que l'anomalie que
l'on cherche contamine la référence. Une valeur extrême déplace la moyenne et gonfle l'écart type,
si bien qu'elle se masque elle-même. La médiane et le MAD ont un point de rupture de 50 % : il
faudrait que la moitié de la fenêtre soit anormale pour que la référence bascule.

Le facteur 0,6745 ramène le MAD à l'échelle d'un écart type pour une loi normale, ce qui permet
d'interpréter le seuil de 3,5 comme on interpréterait « 3,5 σ ».

## 3. Le choix de la référence : résultat central de cette partie

Un détecteur compare un lot à une **référence**. Le choix de cette référence s'est avéré plus
déterminant que le choix de la statistique, et il a été tranché par la mesure, pas par principe.

### 3.1 Référence globale : disqualifiée

Première approche testée : comparer chaque lot à la médiane de toute la série (87 mois).

| Résultat | |
|---|---|
| Mois signalés | 2022-04 et 2022-12 uniquement — deux mois simplement élevés |
| Creux de juillet 2020 (35 229 enregistrements contre 100 471 le mois précédent) | **non détecté** |
| Janvier 2016 (**7 enregistrements**, médiane 76 902) | z = −2,4, sous tout seuil raisonnable |

La cause est la **non-stationnarité** : la série passe d'environ 50 000 enregistrements par mois en
2016 à environ 150 000 en 2022. Mélanger 2016 et 2022 dans une même référence produit une dispersion
si large qu'elle absorbe les anomalies. Une référence globale suppose une série stationnaire ; celle-ci
ne l'est pas.

### 3.2 Fenêtre glissante : retenue pour le volume et le score

Référence = les 12 lots précédents.

| Lot | Volume | z | Verdict |
|---|---|---|---|
| 2020-07 | 35 229 | **−7,00** | critique |
| 2020-08 | 37 320 | −6,70 | critique |
| 2020-10 | 130 879 | +5,87 | critique |
| 2022-10 | 85 135 | −3,53 | avertissement |
| 2023-02 | 55 532 | −4,10 | avertissement |

La fenêtre glissante suit la tendance, donc elle compare chaque lot à son contexte récent plutôt
qu'à une moyenne historique sans rapport.

### 3.3 Référence saisonnière : indispensable pour la dérive de distribution

La fenêtre glissante échoue sur les variables saisonnières. Comparer la distribution des températures
de juin à une référence de 12 mois revient à comparer l'été à la moyenne annuelle : la « dérive »
détectée n'est que le cycle des saisons.

| `temperature_f` | PSI médian | Lots signalés (PSI) | Lots signalés (KS) |
|---|---|---|---|
| Référence fixe du profilage | 1,00 | 99 % | 95 % |
| Fenêtre glissante (12 lots) | 0,85 | 99 % | 95 % |
| **Référence saisonnière** (même mois des années antérieures) | **0,048** | **21 %** | **27 %** |

La référence saisonnière compare juin 2022 à juin 2016–2021 : la saison est neutralisée, et seule la
dérive entre années subsiste. C'est elle qui déclenche les alertes de dérive numérique ; les deux
autres références restent calculées et affichées, sans lever d'alerte.

### 3.4 Les trois références répondent à trois questions différentes

| Référence | Question | Utilisée pour |
|---|---|---|
| Fenêtre glissante (12 lots) | « Quelque chose vient-il de casser ? » | volume, score, complétude |
| Saisonnière (même mois, années antérieures) | « Cette année diffère-t-elle des précédentes ? » | dérive numérique et catégorielle |
| Référence fixe du profilage | « Sommes-nous loin du point de départ ? » | état cumulé, sans alerte |

**Une fenêtre glissante s'adapte à un changement permanent**, ce qui est souhaitable — on ne veut pas
douze mois d'alertes pour un seul événement — mais la rend aveugle à une dérive progressive, puisque
la référence dérive avec les données. C'est mesurable sur ce jeu de données : le saut de régime
d'avril 2019 déclenche une alerte (z = +4,93), puis mai 2019 obtient z = 3,35, **juste sous le seuil
de 3,5**, et le détecteur se tait. L'adaptation a fonctionné, mais de peu. La référence fixe existe
précisément pour couvrir cet angle mort.

Le phénomène s'observe aussi en sens inverse, et plus nettement. Sur `end_lat` (`INC-2022-09`), le
taux de manquants vaut **exactement 0** aux lots 2022-10 et 2023-01 ; le score robuste passe pourtant
de **−5,46 à −3,51**, soit 36 % de magnitude perdue pour une valeur observée identique. La référence
glissante vaut 0,1987 au premier lot et 0,1729 au second : les lots anormaux entrent progressivement
dans la fenêtre qui sert à les juger, la médiane descend et le MAD se resserre. **Un défaut persistant
érode sa propre détectabilité.**

## 4. Deux détecteurs, deux angles morts complémentaires

Résultat le plus utile de cette partie pour justifier l'architecture :

| | Détecte | Ne détecte pas |
|---|---|---|
| `volume` (z glissant sur `row_count`) | juillet 2020 à **z = −7,00** | le saut de régime d'avril 2019 (volume inchangé) |
| `score_drop` (z glissant sur `global_score`) | avril 2019 à **z = +4,93** | juillet 2020 — **z = −2,04**, non signalé |

Juillet 2020 fait chuter le score à 0,9787, mais les douze mois précédents étaient si resserrés
(0,9825 à 0,9929) que l'écart ne pèse que 2 MAD. Inversement, une amélioration de source ne change
pas le nombre d'enregistrements.

**Aucun des deux ne suffit, et ils échouent sur des événements opposés.** C'est une mesure, pas une
opinion, et c'est la justification de faire tourner les deux.

## 5. Dérive catégorielle : Jensen-Shannon plutôt que khi-deux

Le test du khi-deux est le choix naturel pour comparer deux distributions catégorielles. Il a été
écarté pour une raison précise : **sa puissance croît avec la taille de l'échantillon**. Avec 50 000
à 190 000 enregistrements par lot, un écart de distribution négligeable devient statistiquement
« significatif ». Le test répond à « cet écart est-il dû au hasard ? » alors que la question posée
est « cet écart est-il important ? ».

La **distance de Jensen-Shannon** mesure directement l'ampleur de l'écart, sur une échelle bornée
[0, 1] indépendante de la taille de l'échantillon. Elle est donc comparable d'un lot à l'autre malgré
des volumes allant du simple au quadruple.

Les valeurs absentes et vides sont exclues de ce calcul : leur évolution est déjà mesurée par
`completeness_drift`, et les compter deux fois reproduirait l'erreur corrigée en partie 2.

## 5 bis. Dérive de schéma : le lot contre le contrat

Les détecteurs précédents supposent que le lot a la forme attendue. `schema_drift`
(`src/anomaly/schema_drift.py`) le vérifie : chaque lot est comparé au contrat de données
`config/schema.yml`, référence fixe notée `contract`. Trois contrôles :

| Contrôle | Question | Sévérité |
|---|---|---|
| `missing_column` | Une colonne du contrat est-elle absente des fichiers du lot ? | critique |
| `type_changed` | Une colonne typée a-t-elle cessé d'être convertible vers son type ? | critique |
| `unexpected_column` | Le lot contient-il une colonne que le contrat ne déclare pas ? | avertissement |

Une colonne absente ou retypée casse tous les traitements qui l'utilisent ; une colonne en trop ne
casse rien, elle signale seulement un contrat à mettre à jour. D'où les deux niveaux.

**Les colonnes sont lues dans les fichiers du lot, pas dans le dataset.** Spark, en lisant l'ensemble
des partitions, fusionne leurs schémas : une colonne supprimée d'un seul mois y apparaîtrait remplie
de `NULL`, impossible à distinguer d'une colonne présente mais vide. Or ce sont deux défauts
différents — le second est un défaut de complétude, déjà mesuré par `completeness_drift`. Le
détecteur lit donc les métadonnées (*footers*) des fichiers Parquet de chaque partition, sans lire
une seule donnée et sans Spark.

**Le type est lu dans les valeurs, pas dans le format de stockage.** La couche bronze stocke toutes
les colonnes en `string` (décision n° 1 de `CLAUDE.md`) : le type Parquet ne change jamais. Un
changement de type à la source se manifeste par des valeurs qui cessent de se convertir. Le seuil
(`type_changed_rate`, 50 %) sépare deux défauts de nature différente :

- **sous le seuil**, quelques valeurs illisibles : un défaut de **conformité**, compté valeur par
  valeur par les règles `CONF_*` ;
- **au-dessus**, la majorité des valeurs n'a plus le type déclaré : c'est la **colonne** qui a
  changé.

Sur les données réelles, le taux maximal observé est 0 ; la faute `corrupt_format` de l'injection en
produit environ 1 % ; un changement de type complet, 100 %. Le seuil de 50 % est loin des deux
situations, ce qui le rend insensible à sa valeur exacte.

**Un lot sain est déclaré sain.** Chaque contrôle est écrit dans `anomalies.csv` même quand il
passe (`severity = none`) : 46 contrôles de présence, 29 contrôles de type (une colonne `string` ne
peut pas cesser d'être une chaîne) et un contrôle de colonne inattendue par lot. `make detect` conclut
par une ligne explicite :

```
schema_drift: 87/87 batches match the contract (46 columns; 0 missing, 0 unexpected, 0 retyped)
```

Sur ce jeu de données, **les 87 lots sont conformes** : ils proviennent tous du même fichier CSV,
converti en une fois, et partagent donc le même schéma. Ce résultat est attendu, et il est écrit
plutôt que déduit de l'absence d'alerte — un silence peut aussi signifier qu'un contrôle n'a pas
tourné. Pour la même raison, si l'étape Spark est sautée (`--skip-distribution`), la sortie dit
`type check NOT run` au lieu d'afficher un lot sain.

**Une colonne inattendue doit pouvoir se refermer.** Défaut trouvé par les tests : une colonne en
trop n'était évaluée que dans les lots où elle apparaissait ; son alerte, privée de lots normaux,
restait ouverte indéfiniment après sa disparition. Une colonne vue une fois hors contrat est donc
réévaluée dans chaque lot suivant (saine quand elle a disparu), et l'hystérésis la referme
normalement.

Contrairement aux détecteurs statistiques, tous les lots sont évalués, y compris les petits : une
colonne absente d'un lot de 7 lignes est tout aussi absente.

## 6. Seuils et niveaux d'alerte

Tous les seuils sont dans `config/settings.yml`.

| Détecteur | Statistique | Avertissement | Critique |
|---|---|---|---|
| `volume`, `score_drop`, `completeness_drift` | z robuste | \|z\| > 3,5 | \|z\| > 5,0 |
| `distribution_drift` | PSI | > 0,10 | > 0,25 |
| `distribution_drift` | KS (sur déciles) | > 0,10 | > 0,20 |
| `categorical_drift` | distance JS (base 2) | > 0,10 | > 0,20 |
| `schema_drift` | colonne inattendue / absente ou taux d'illisibles > 50 % | colonne inattendue | colonne absente ou retypée |

Les bandes du PSI (0,1 et 0,25) sont la convention du domaine, issue du *credit scoring*.
L'expérience D les confronte à la vérité terrain de l'injection (`06_experiments.md`, section 5) :
le décalage injecté de +15 °F passe le PSI saisonnier de 0,012 à 1,99, très au-delà du seuil
critique, alors que la même colonne non modifiée reste sous le seuil d'avertissement. Un balayage
des seuils pour tracer une courbe précision-rappel n'a **pas** été fait : avec deux fautes visant les
détecteurs, une telle courbe n'aurait aucune valeur statistique.

### Lots non évaluables

Deux situations sont enregistrées explicitement plutôt que traitées comme normales :

- **`skipped_small`** : moins de 1 000 enregistrements. Concerne 2016-01 (**7 lignes**) et 2016-02
  (985). Sur 7 lignes, un seul enregistrement déplace un taux de 14 points : tout score y est du
  bruit.
- **`insufficient_history`** : les 12 premiers lots pour un détecteur à fenêtre glissante, et toute
  l'année 2016 pour la référence saisonnière, qui exige au moins une année antérieure.

Un lot pour lequel on ne peut rien dire ne doit pas être affiché comme un lot sain.

## 7. Alertes, déduplication et incidents

Une **anomalie** est une évaluation ; une **alerte** est une condition. Une condition qui reste vraie
produit **une** ligne d'alerte, avec `first_seen`, `last_seen` et un compteur de lots — pas une
alerte par lot (déduplication, toujours active : les cinq conditions vraies sur la totalité des 85
lots évalués donnent exactement cinq lignes). Trois politiques d'alerte s'y ajoutent, toutes
réglées dans `config/settings.yml` (`anomaly.alerts`) :

1. **Seuil d'ouverture `min_severity: warning`** : un niveau `info` reste visible dans
   `anomalies.csv` mais n'ouvre pas d'alerte. Un niveau `info` signifie « à regarder », pas « à
   traiter ».
2. **Fusion PSI/KS (`merge_metrics`)** : les deux statistiques mesurent la même distribution sur la
   même colonne. Elles forment **une** condition (métrique `ks+psi`), au pire des deux niveaux.
3. **Hystérésis (`close_after: 3`)** : une condition n'est refermée qu'après 3 lots normaux
   consécutifs. Sans cela, une condition oscillant autour du seuil ouvre un nouvel épisode à chaque
   passage — `temperature_f`/KS en comptait 13 à elle seule.

S'y ajoute le choix de référence de la section 3.3, appliqué aussi à la dérive catégorielle : seule
la référence **saisonnière** ouvre des alertes de dérive (`report_only` pour les références fixe et
glissante, qui restent calculées et affichées).

### Effet mesuré de chaque politique

Politiques appliquées cumulativement aux mêmes 20 967 évaluations (`exports/anomalies.csv`) ; seule
la construction des alertes change, aucun score de détecteur ne bouge.

| Étape | `volume` | `score_drop` | `completeness_drift` | `distribution_drift` | `categorical_drift` | **Total** | Incidents |
|---|---|---|---|---|---|---|---|
| Aucune politique (seuil `info`, 3 références) | 8 | 2 | 88 | 428 | 175 | **701** | 80 |
| + `min_severity: warning` | 7 | 2 | 76 | 428 | 175 | 688 | 80 |
| + référence saisonnière seule pour la dérive | 7 | 2 | 76 | 175 | 39 | 299 | 62 |
| + fusion PSI/KS | 7 | 2 | 76 | 90 | 39 | 214 | 55 |
| + hystérésis `close_after: 3` (**final**) | **6** | **2** | **64** | **60** | **24** | **156** | **46** |

La référence saisonnière est de loin le levier principal (−389 alertes, dont −136 en dérive
catégorielle). Elle est **justifiée par la mesure** (section 3.3), pas par l'envie de réduire le
compteur : les autres politiques suppriment des doublons, celle-ci supprime des faux positifs dus
aux saisons.

**Valeurs de référence inchangées** — vérifiées après la mise en place des politiques, puisqu'elles
n'agissent que sur la construction des alertes :

| Valeur | Avant | Après |
|---|---|---|
| `volume`, 2020-07 | z = −7,00 | z = −6,997 → **−7,00** |
| `score_drop`, 2019-04 | z = +4,93 | z = +4,925 → **+4,93** |

Deux exécutions successives de `make detect` produisent des fichiers `anomalies.csv` et `alerts.csv`
identiques à l'octet près.

**Incidents.** Les alertes ouvertes sur un même lot partagent un `incident_id`. Juillet 2020 en est
l'illustration : le détecteur de volume signale la chute (z = −7,00), `completeness_drift` signale
neuf colonnes météo dont le taux d'absence augmente anormalement, et `distribution_drift` signale
`end_lat`. `INC-2020-07` regroupe ces onze alertes, puis se referme après 2020-08.

**Le regroupement ne suffit pas à nommer la cause.** L'interprétation initiale — une défaillance de
collecte météo — était fausse. L'attribution du score par règle (`02`, §5.4) puis une ventilation par
`Source` montrent qu'il s'agit d'une **panne de Source1** (65 266 enregistrements en juin, 189 en
juillet), seule source à fournir les coordonnées de fin. Aucun détecteur ne la nomme directement :
le taux d'absence de `end_lat` varie chaque mois avec le mélange des sources (MAD de 16 points), si
bien que son passage à 99,5 % d'absence n'obtient qu'un z de 1,68 en fenêtre glissante. Les alertes
météo sont réelles mais secondaires (environ 3 points de présence perdus dans Source2).

L'incident montre donc à la fois l'intérêt et la limite du regroupement : il dit *quand* et *combien de
signaux*, l'attribution dit *quoi*. Une plateforme d'observabilité doit produire un diagnostic, pas
une liste ; ici, c'est la combinaison des deux qui le produit.

### 7.1 Notification des alertes (`make notify`)

`src/anomaly/notify.py` lit `exports/alerts.csv` et diffuse les incidents critiques ouverts par un
**transport** au choix : `make notify TRANSPORT=dryrun|webhook|email` (`dryrun` par défaut). Le
tableau de bord sert à *consulter* ; une notification *interrompt* quelqu'un : la sélection est donc
volontairement plus stricte que celle des alertes.

- **Seules les alertes `critical` encore ouvertes (`still_open`) sont envoyées.** Une alerte refermée
  relève de l'historique, consultable dans le tableau de bord ; un `warning` signifie « à regarder »,
  pas « à traiter » (même logique que `min_severity` ci-dessus). Le niveau est réglé dans
  `config/settings.yml` (`notify.severity`).
- **L'unité de notification est l'incident, pas l'alerte.** Les alertes ouvertes sur un même lot
  partagent un `incident_id` (une cause commune, section 7) : elles sont envoyées ensemble. Sur les
  données réelles : **21 alertes critiques ouvertes sur 156, regroupées en 12 incidents**.
- **La forme du message dépend du canal.** `webhook` : un POST JSON par incident (champ `text`
  lisible, format des webhooks entrants de type Slack/Mattermost, et les alertes complètes sous
  `incident`) — un canal de discussion se lit message par message. `email` : **un seul digest par
  exécution**, sujet `[DQ] N incident(s) critique(s) ouvert(s) - <dernier lot>`, un bloc par
  incident, `exports/alerts.csv` joint s'il fait moins de 1 Mo — douze courriels pour une même
  exécution seraient du bruit dans une boîte de réception.
- **Le digest est rédigé pour être lu, pas pour être complet.** Courriel `multipart/alternative` :
  une partie HTML et une partie texte, construites à partir du même modèle, donc incapables de se
  contredire. La partie texte fait référence (tests, enregistrement de simulation). Le contenu
  est en français, mais les noms de colonnes, de détecteurs et de métriques restent des
  identifiants et ne sont pas traduits. L'ordre est **le plus récent d'abord**, parce qu'on agit sur ce qui vient de
  casser ; dans un incident, les alertes sont triées par colonne. Structure : une ligne d'en-tête
  (`12 incidents critiques ouverts · 21 alertes · données jusqu'au lot 2023-03`), un tableau de
  synthèse d'une ligne par incident, puis un bloc par incident. Chaque information n'apparaît
  qu'une fois : l'intervalle de lots une fois par incident, le détecteur une fois par alerte, « ouvert »
  une seule fois dans l'en-tête. Chaque alerte commence par la **colonne**, ce qu'on cherche en premier :
  `precipitation_in · completeness_drift vs baseline · 85 lots`, suivie des valeurs observée et de
  référence et du score, à l'ouverture et au dernier lot (lus dans `exports/anomalies.csv`).
  **Règle : la sévérité d'un incident est toujours justifiée par au moins une ligne de son bloc.**
  Une alerte prend la pire sévérité atteinte pendant son épisode, qui peut se situer entre
  l'ouverture et le dernier lot : `INC-2022-09` est critique alors que ses deux lots extrêmes ne
  sont qu'en avertissement. Une troisième ligne, marquée `pire`, montre alors ce lot. Il est choisi
  comme dans `build_alerts` : le premier lot de l'épisode qui atteint le niveau maximal. Sur les données
  réelles : 8 lignes `pire`, aucun incident non justifié. Si `anomalies.csv` manque ou est plus
  ancien que `alerts.csv`, la règle ne peut pas être tenue : un avertissement est journalisé, sans
  bloquer l'envoi.
  Le score est nommé selon ce qu'il est : `z` pour la référence glissante, `écart` pour la
  référence fixe, PSI, KS ou JS pour les divergences. Les appeler tous « z-score » serait faux.
- **Un HTML qui survit aux clients de messagerie.** Styles en ligne uniquement (les blocs `<style>`
  et les feuilles externes sont supprimés par de nombreux clients), mise en page en tableaux, sans
  flexbox, grille, image, police ni lien externes ; 680 px de large au plus ; police à chasse fixe pour
  les nombres afin d'aligner les colonnes. La sévérité est une pastille dont le fond **et** le texte
  sont fixés explicitement, pour rester lisible si le client inverse les couleurs en mode sombre.
  Le pied de page n'annonce la pièce jointe que si elle est réellement jointe.
- **Transports interchangeables.** Chaque transport est une fonction `send(subject, body, payload)
  -> bool`, enregistrée dans le dictionnaire `TRANSPORTS` ; les tests y substituent un faux, sans
  aucun appel réseau. Bibliothèque standard uniquement (`urllib`, `smtplib`, `email.message`) :
  aucune dépendance ajoutée. SMTP : port 465 → `SMTP_SSL` ; tout autre port (587 par défaut) →
  `SMTP` puis `STARTTLS` obligatoire, pour que le mot de passe ne circule jamais en clair. Délai de
  connexion de 15 s (`notify.smtp_timeout_seconds`), 10 s par POST (`notify.timeout_seconds`).
- **Configuration par l'environnement uniquement** (`.env`, jamais versionné) : `ALERT_WEBHOOK_URL`
  pour le webhook ; `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD`, `ALERT_EMAIL_FROM`,
  `ALERT_EMAIL_TO` pour le courriel. Si la configuration du transport choisi est incomplète,
  l'exécution **bascule en simulation** de ce transport, le signale dans les journaux et dans la
  ligne de résumé (`FALLBACK: …`), et ne plante pas. L'URL et le mot de passe n'apparaissent jamais
  dans les journaux ni dans les fichiers produits.
- **Simulation par défaut, hors ligne.** `dryrun` écrit dans `results/notifications/dryrun.jsonl`
  ce que *chaque* transport aurait envoyé (champ `transport`) : la démonstration montre la forme
  réelle des messages sans réseau. Une simulation n'écrit rien dans `sent.csv`, sinon un envoi réel
  ultérieur sauterait ces incidents.
- **Pas de doublon d'une exécution à l'autre.** Chaque tentative est consignée dans
  `results/notifications/sent.csv`, une ligne par (incident, transport), avec son statut (`sent` ou
  `failed`). La clé de déduplication est `(incident_id, batch_id, transport)` : changer de transport
  renvoie une fois, le même transport ne renvoie jamais. Le journal est réécrit après *chaque*
  message : une exécution interrompue ne renvoie pas ce qui est déjà parti. `--force` contourne la
  déduplication ; `--since AAAA-MM` limite aux incidents ouverts à partir de ce lot.
- **Un échec d'envoi n'interrompt pas l'exécution.** Un transport ne lève jamais d'exception : il
  journalise l'erreur et renvoie `False`. L'incident est consigné `failed` et sera retenté à
  l'exécution suivante. Le code de sortie reste 0 : une panne du serveur de courriel ne doit pas
  faire échouer la chaîne de traitement ; l'échec est visible dans le résumé et dans `sent.csv`.

**Portée temporelle.** La notification suppose que le dernier lot traité est le plus récent. En
déploiement incrémental, `still_open` signifie « ouverte à l'instant présent ». Sur un rejeu
historique, comme ici, elle signifie « ouverte à la fin du rejeu » — le mécanisme est identique,
seule la référence temporelle change. C'est précisément la raison d'être de l'option `--since`, qui
restreint la notification aux incidents ouverts à partir d'un lot donné.

## 8. Injection de fautes : construire la vérité terrain

### 8.1 Pourquoi c'est indispensable

Le profilage (`01`) a établi que le dataset ne contient **aucun doublon et aucune valeur illisible**.
Les dimensions *Unicité* et *Conformité* obtiennent donc un score de 1 sur les données réelles.
L'efficacité des règles ne peut pas se mesurer sur des défauts qui n'existent pas : il faut en
introduire dont on connaît exactement la nature et l'emplacement.

### 8.2 Les types de fautes

Chaque type vise une règle précise, pour que l'expérience D puisse rapporter précision et rappel
**par règle** plutôt qu'un chiffre global.

| Faute | Effet | Règle visée |
|---|---|---|
| `null_out` | vide une colonne à un taux donné | `COMP_*` |
| `duplicate_rows` | recopie des enregistrements | `UNIQ_ID`, `UNIQ_ROW` |
| `swap_coordinates` | permute latitude et longitude | `VAL_LAT`, `VAL_LNG` |
| `break_order` | place `end_time` avant `start_time` | `CONS_END_AFTER_START` |
| `out_of_range` | pousse une valeur au-delà d'une borne physique | `VAL_*` |
| `corrupt_format` | écrit du texte dans une colonne numérique | `CONF_*` |
| `drop_fraction` | supprime une part des enregistrements | détecteur `volume` |
| `shift_distribution` | décale une colonne numérique | `distribution_drift` |
| `drop_column` | supprime une colonne du fichier | `schema_drift` (`missing_column`) ; `COMP_*` de la colonne |
| `add_column` | ajoute une colonne hors contrat | `schema_drift` (`unexpected_column`) |
| `retype_column` | remplace les valeurs d'une colonne typée par du texte | `schema_drift` (`type_changed`) ; `CONF_*` de la colonne |

`drop_fraction` et `shift_distribution` ne déclenchent **aucune règle** — vérifié sur 2022-08, où un
décalage de +15 °F ne fait bouger aucun compteur de règle. C'est voulu : elles valident les
détecteurs, pas les règles.

Les trois fautes de schéma agissent sur une colonne entière, donc sur toutes les lignes : chacune est
**seule dans son lot** (2022-09, 2022-10, 2022-11), faute de quoi la garantie « une faute par
enregistrement » tomberait. Elles sont journalisées comme les autres dans `row_faults.csv`, avec pour
lignes celles qui ont **perdu** une valeur (`drop_column`), dont la valeur a été **retypée**
(`retype_column`) ou qui ont **reçu** la nouvelle colonne (`add_column`). Pour les règles, une
colonne supprimée est absente sur chaque ligne : l'expérience D la lit à travers le contrat, et
`COMP_VISIBILITY` doit signaler exactement les lignes qui avaient une valeur.

### 8.3 Un piège méthodologique découvert sur les données réelles

La première version injectait les fautes dans des enregistrements choisis au hasard. Deux effets
parasites sont apparus :

- `duplicate_rows` recopiait des enregistrements **déjà défectueux**, ajoutant 243 échecs sur
  `COMP_END_LAT`, règle que personne ne visait ;
- `break_order` touchait un enregistrement durant déjà plus de 30 jours et **supprimait** un échec
  existant de `CONS_DURATION`.

Dans les deux cas, la variation du compteur d'une règle cesse d'égaler le nombre de fautes injectées,
et la vérité terrain est contaminée.

**Correction** : les six fautes visant une règle ne touchent que des enregistrements qui passent
**toutes** les règles. Sur 2022-06, 31 169 enregistrements sur 129 264 (24 %) sont exclus à ce titre.

**Limite assumée** : le banc d'essai mesure donc la détection sur des enregistrements sains. C'est le
comportement que l'on veut caractériser — « si ce défaut existe, la règle le voit-elle ? » — mais ce
n'est pas un échantillon représentatif des enregistrements réels, dont un quart porte déjà un défaut.

### 8.4 Garanties de reproductibilité

- Générateur aléatoire **initialisé par une graine** : deux exécutions produisent des fichiers
  identiques à l'octet près.
- Enregistrements identifiés par `id`, jamais par position : la sélection ne dépend pas de l'ordre
  physique des données.
- **Une seule faute par enregistrement** dans un lot : chaque nouvel échec a une cause unique.
- L'injecteur **n'écrit jamais dans `data/bronze/`** ; il produit une copie dans `data/injected/`, et
  un test vérifie que les fichiers source sont inchangés.
- Journal de vérité terrain en **format long** : `results/injection/row_faults.csv`, une ligne par
  `(batch_id, fault_id, fault_type, target_rule_id, row_id)`. L'expérience D peut donc faire une
  **jointure au niveau de l'enregistrement** plutôt qu'une comparaison de compteurs — la différence
  entre une preuve et un faisceau d'indices.

## 9. Résultats sur les données réelles

27 579 évaluations sur 87 lots (2 écartés pour volume insuffisant par les détecteurs statistiques) ;
**156 alertes** (25 encore ouvertes au dernier lot), regroupées en **46 incidents**.

L'ajout de `schema_drift` apporte 6 612 évaluations, toutes saines, et **ne change aucune alerte** :
`alerts.csv` est identique à l'octet près avant et après, et les 20 967 évaluations des autres
détecteurs sont inchangées.

| Détecteur | Évaluations | Composition | Alertes | dont critiques | Référence qui alerte |
|---|---|---|---|---|---|
| `volume` | 87 | 1 par lot | **6** | 1 | glissante |
| `score_drop` | 87 | 1 par lot | **2** | 0 | glissante |
| `completeness_drift` | 8 004 | 46 colonnes × 87 lots × 2 références | **64** | 53 | glissante (55), fixe (9) |
| `distribution_drift` | 6 786 | 13 colonnes × 87 lots × 2 métriques × 3 références | **60** | 30 | saisonnière |
| `categorical_drift` | 6 003 | 23 colonnes × 87 lots × 3 références | **24** | 11 | saisonnière |
| `schema_drift` | 6 612 | 87 lots × (46 présences + 29 types + 1 colonne inattendue) | **0** | 0 | contrat |
| **Total** | **27 579** | | **156** | **95** | |

### Anomalies réelles identifiées

| Événement | Détecteur | Mesure |
|---|---|---|
| Panne de Source1, juillet–août 2020 | `volume` + `completeness_drift` + `distribution_drift` | z = −7,00 ; Source1 : 65 266 → 189 ; `INC-2020-07` |
| Changement de régime, avril 2019 | `score_drop` | z = +4,93 ; score 0,9701 → 0,9842 ; enrichissement météo (`02`, §5.4) |
| Changement de régime, septembre 2022 | `score_drop` | z = +3,76 ; 5 lots |
| Pics de volume 2017-08, 2018-10, 2019-10, 2020-10 | `volume` | z de +4,4 à +5,9 |
| Fin de collecte, février–mars 2023 | `volume` | z = −4,10 ; alerte toujours ouverte |
| Absence durable de `precipitation_in`, `wind_chill_f` | `completeness_drift` | ouvertes depuis 2016-03 |
| Absence de `end_lat` / `end_lng` | `completeness_drift` | ouvertes depuis 2021-06 |

### Sur le nombre d'alertes

Le volume d'alertes a été réduit tant que la réduction supprimait du bruit, **et pas au-delà**. Après
la référence saisonnière et les trois règles de politique, ce qui reste provient de dérives réelles :
`distance_mi` dérive dans 88 % des lots et `pressure_in` dans 79 % par rapport au même mois des
années antérieures, parce que les sources et la couverture géographique du dataset ont changé entre
2016 et 2023.

Réduire davantage reviendrait à régler le thermomètre pour obtenir la température voulue. Le nombre
final est donc présenté tel quel, avec une réserve : **25 des 84 alertes de dérive saisonnière ont
été ouvertes sur une seule année de comparaison** (21 en 2017, 4 en début 2018, dont les mois
homologues de 2016 sont écartés pour volume insuffisant). Leur message le signale (« opened on
low-confidence evidence ») et l'évaluation correspondante porte `confidence = low`.

## 10. Limites

1. **La référence saisonnière exige des années d'historique.** Toute l'année 2016 est
   `insufficient_history`, et 2017 ne dispose que d'une année de comparaison. Une méthode qui a besoin
   de sept ans de données pour bien fonctionner est inutilisable sur un flux nouvellement instrumenté.
2. **La référence fixe du profilage inclut les lots qu'elle évalue**, puisqu'elle est calculée sur
   l'intégralité du dataset. Acceptable pour un suivi d'état, méthodologiquement discutable pour une
   détection : en production, elle serait calculée sur une fenêtre de référence figée.
3. **La statistique KS est calculée sur les classes de déciles**, pas sur les valeurs exactes : c'est
   une borne inférieure de la statistique réelle.
4. **Les seuils sont conventionnels.** Les bandes du PSI viennent du *credit scoring*, et 3,5 MAD
   est un usage. L'expérience D les confronte à deux fautes injectées, pas à une courbe complète.
5. **Le détecteur de volume ne voit pas une perte de 40 %** en 2022-07 (expérience D : z = −1,96).
   Sur les 12 mois précédents, le volume mensuel varie de 113 333 à 196 687 enregistrements
   (MAD = 13,4 % de la médiane) ; à ce point de la série, il faut **une perte d'environ 70 %** pour
   atteindre le seuil d'avertissement. Le z-score robuste mesure l'écart par rapport à la
   variabilité *habituelle* : sur une série aussi irrégulière, une panne partielle reste dans le
   bruit. Une référence saisonnière pour le volume, ou un contrôle de complétude par source
   (`Source`), serait la piste à explorer.
6. **Le banc d'essai porte sur des enregistrements sains** (section 8.3).
7. **Aucune dérive de schéma sur données réelles** : les 87 lots proviennent du même fichier CSV
   et partagent le même schéma. Le contrôle n'est démontrable que par injection (expérience D :
   3 fautes sur 3 détectées, aucune fausse alerte sur 12 lots).
8. **Un changement de type masque les défauts de validité de la colonne.** Une valeur illisible
   n'est pas contrôlée par sa règle de plage (décision n° 5). Sur 2022-11, `VAL_DISTANCE` signalait
   3 distances physiquement impossibles ; après changement de type, ces 3 signalements
   **disparaissent**. Le comportement est cohérent, mais un changement de schéma peut faire baisser
   un compteur d'erreurs : c'est `schema_drift` qui rend la situation visible.
9. **Le contrôle de colonnes lit les fichiers du lot.** Il suppose une partition par lot, comme dans
   le bronze ; une source qui livrerait un lot réparti sur plusieurs schémas serait vue comme
   l'union de leurs colonnes.
10. **Une référence fixe bimodale produit une alerte structurellement incapable de se refermer.**
    L'alerte de `precipitation_in` est ouverte depuis **85 lots consécutifs**. La colonne était
    manquante à 92,8 % au début de la série et à 5,9 % à la fin ; la référence fixe vaut 28,51 %,
    soit la moyenne de deux régimes incompatibles. Elle ne décrit **aucune période réellement
    observée**, et l'hystérésis ne peut donc jamais la refermer : la série devrait revenir à une
    valeur qu'elle n'a jamais occupée durablement. `wind_chill_f` suit exactement le même profil
    (86,8 % puis 4,0 %, référence à 25,87 %). La correction ne relève pas de l'hystérésis mais de la
    référence : détecter qu'une référence fixe est bimodale et refuser de l'utiliser, ou la segmenter
    par régime. C'est le pendant de l'érosion décrite au §3.4 — une référence fixe n'oublie jamais,
    une référence glissante oublie trop vite, et c'est pourquoi le système en compare trois.
11. **Le regroupement en incidents est temporel, pas causal.** Il réunit les symptômes apparus dans
    la même fenêtre, sans aucune notion d'entité. Sur juillet 2020 ce choix s'est révélé correct
    (§7). Ailleurs il fragmente une évolution unique : parmi les 12 incidents critiques encore
    ouverts, **trois portent sur `end_lat`** — complétude contre référence fixe, complétude contre
    fenêtre glissante, et distribution contre référence saisonnière. Trois références franchissent
    leurs seuils à trois moments différents sur la même colonne, et produisent trois incidents là où
    un seul changement est en cause. Un second axe de regroupement, par colonne, les fusionnerait ;
    il n'a pas été implémenté, et le cas n'est apparu qu'en lisant un digest de notification réel.
12. **Le seuil est symétrique : une amélioration est signalée comme une dégradation.** Au dernier
    lot, `end_lat` et `end_lng` atteignent **0 % de valeurs manquantes** contre une référence fixe à
    44,03 % ; l'écart vaut −0,4403 et la sévérité calculée est **critique**. Le système lève donc une
    alerte critique parce que la donnée est devenue parfaite. Le comportement est assumé — pour un
    système de *qualité*, un changement de régime non annoncé est un risque dans les deux sens, et un
    passage brutal de 44 % à 0 % signale une modification du pipeline amont qui mérite d'être vue.
    Mais la **restitution** n'est pas assez fine : un système opérationnel enverrait la dégradation
    en alerte et l'amélioration en information, avec le même seuil de détection et deux canaux
    différents. C'est une amélioration de la couche de notification, pas de la couche de détection.