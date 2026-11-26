# 05 — Partie 5 : Tableau de bord Power BI

Le guide opérationnel de construction se trouve dans `dashboard/GUIDE.md`. Ce document traite des
**choix de conception** et de ce que le tableau de bord montre.

## 1. Alimentation des données

Power BI Desktop s'exécute sous Windows, les tables sont produites dans WSL. Le rapport lit
directement le dossier `exports/` par un chemin UNC (`\\wsl.localhost\<distro>\home\<user>\dq-observability\exports`),
sans copie intermédiaire : une nouvelle exécution de `make pipeline` ou `make detect` est reprise par
un simple **Actualiser**.

Six fichiers, importés **séparément** :

| Table | Lignes | Rôle |
|---|---|---|
| `batch_metrics` | 87 | une ligne par lot — pivot du modèle |
| `rule_results` | 4 263 | 87 lots × 49 règles |
| `attribute_completeness` | 4 002 | 87 lots × 46 colonnes |
| `anomalies` | 27 579 | une ligne par évaluation de détecteur, contrôles de schéma compris |
| `alerts` | 156 | une ligne par condition dédupliquée |
| `score_contributions` | 4 214 | 86 transitions × 49 règles |

> L'option « Dossier → Combiner et transformer » a été écartée : elle empile des fichiers partageant
> un même schéma, alors que les six tables en ont six différents. Elle aurait superposé les lignes de
> `rule_results` à celles de `batch_metrics`.

## 2. Modèle de données

Schéma en étoile, `batch_metrics` au centre — c'est la seule table à une ligne par lot, elle joue
donc le rôle de dimension temporelle pour les cinq autres.

```mermaid
flowchart TB
    BM[batch_metrics<br/>87 lignes] --> RR[rule_results]
    BM --> AC[attribute_completeness]
    BM --> AN[anomalies]
    BM --> AL[alerts]
    BM --> SC[score_contributions]
```

Cinq relations **un-à-plusieurs**, `batch_metrics[batch_id]` du côté « 1 », filtre croisé **unique**.

### Deux pièges de typage, résolus avant toute visualisation

**`batch_id` doit rester du texte.** Power BI interprète `2016-03` comme une date (1ᵉʳ mars 2016).
La clé de jointure cesse alors de correspondre, et l'affichage devient ambigu entre conventions
française et américaine.

**`batch_date` doit être une vraie date.** Cette colonne est créée en Power Query par
`#date([year], [month], 1)`. Restée en texte, elle provoque deux défauts dont un seul est visible :

- un tri **alphabétique** — `9/1/2022`, `9/1/2021`, … puis `8/1/2022` ;
- plus insidieux, toute mesure utilisant `MAX(batch_date)` renvoie le maximum *alphabétique*,
  `"9/1/2022"`. La carte « Score dernier lot » affichait ainsi le score de **septembre 2022**
  (0,9975) au lieu de celui de mars 2023 (0,997849). Une valeur plausible, donc indétectable sans
  contrôle explicite.

Ces deux points sont la raison pour laquelle le guide impose de vérifier les types **avant** de
construire quoi que ce soit.

## 3. Mesures : trois décisions d'agrégation

Le principe général : **un taux ne s'additionne pas**. Posé brut dans un visuel, Power BI le somme —
un « taux de conformité » de 96,53 est la somme d'une centaine de ratios. Chaque taux est donc
recalculé à partir de ses comptages.

### 3.1 Score global pondéré par le volume

```dax
Score global pondéré = DIVIDE(
    SUMX(batch_metrics, batch_metrics[global_score] * batch_metrics[row_count]),
    SUM(batch_metrics[row_count])
)
```

Une moyenne simple donnerait à janvier 2016 (**7 enregistrements**) le même poids qu'à avril 2022
(**196 687**). Le score affiché doit refléter la qualité des **données**, pas la moyenne des lots.

C'est la même propriété que celle qui a fait écarter le score par enregistrement (`02` §4) et qui
impose, dans la vérification streaming, d'additionner les compteurs plutôt que de moyenner les scores
des micro-lots (`04` §6) : **un score est un rapport, pas une moyenne.** Trois couches différentes,
la même contrainte.

### 3.2 Complétude pondérée, et non moyenne des taux par lot

```dax
Complétude pondérée = 1 - DIVIDE(
    SUM(attribute_completeness[missing_count]),
    SUM(attribute_completeness[row_count])
)
```

Même raisonnement, et l'écart est mesurable : la moyenne non pondérée des 87 taux donne **0,48** pour
`end_lat`, contre **0,5597** en pondéré — soit exactement la valeur du profilage (`01` §4 :
3 402 762 absents sur 7 728 394). Les petits lots de 2016, dont la complétude est bien moindre,
tirent la moyenne simple vers le bas.

Le sujet demande « le taux de complétude par attribut » : c'est le taux **sur le dataset**, donc le
pondéré.

### 3.3 Couverture : lire la valeur stockée plutôt que la recalculer

```dax
Couverture = AVERAGE(rule_results[coverage])
```

C'est l'exception à la règle du recalcul. Reconstruire
`SUM(evaluated_count) / SUM(batch_row_count)` donne **2,09** pour la dimension *Conformité* : la règle
`CONF_BOOLEANS` contrôle 13 colonnes par ligne, donc son `evaluated_count` vaut treize fois la taille
du lot. La colonne `coverage` écrite par le pipeline tient déjà compte de ce facteur.

**Principe retenu** : recalculer un taux à partir de ses comptages, **sauf** lorsque la valeur stockée
encode une information que les comptages ne portent pas.

## 4. Les quatre pages

### Page 1 — Vue d'ensemble

Elle répond à une seule question sans défilement : *mes données vont-elles bien ?* Les six visuels
exigés par le sujet y figurent.

| Visuel | Valeur |
|---|---|
| Carte — enregistrements analysés | **7 728 394** |
| Carte — score du dernier lot | **99,78 %** |
| Carte — lots traités | **87** |
| Carte — alertes ouvertes | **25** |
| Courbe — évolution du score | 87 points, axe Y **0,96–1,00** |
| Barres — complétude par attribut | `end_lat` 0,56 … `pressure_in` 0,98 |
| Barres — erreurs par dimension | complétude 11 706 659 … unicité **0** |

**L'axe Y de la courbe est fixé à 0,96–1,00.** Sur une échelle de 0 à 1, toute la variation se tasse
dans les 4 % supérieurs et les quatre régimes de qualité disparaissent. Ainsi réglée, la courbe montre
le palier de 2016-2018, le saut d'avril 2019, le creux de juillet 2020 et la montée jusqu'en 2023.

**L'échelle des erreurs reste linéaire.** Une échelle logarithmique aurait rendu les cinq barres
comparables, alors que l'écart de quatre ordres de grandeur **est** le résultat : la complétude est la
seule dimension à fort signal, l'unicité vaut exactement zéro (`02` §6.1). Des étiquettes de données
rendent les petites valeurs lisibles sans fausser les proportions. Le logarithme était de toute façon
impossible : `log(0)` n'existe pas, et l'unicité vaut 0.

### Page 2 — Détail par règle

- **Matrice** `dimension` → `rule_id` : erreurs, taux de conformité, couverture, avec barres de
  données sur les erreurs.
- **Table des règles à faible couverture** (< 70 % du lot évalué) — le visuel le plus instructif :

| Règle | Couverture | Taux de conformité |
|---|---|---|
| `CONS_WIND_CHILL` | 0,63 | **1,00** |
| `VAL_PRECIP` | 0,59 | **1,00** |

Deux règles annonçant une conformité **parfaite** en n'évaluant qu'environ 60 % des données. En
filtrant sur **2017** dans le segment, `CONS_WIND_CHILL` tombe à **0,008** — conformité parfaite sur
0,8 % des données de l'année, `wind_chill_f` n'étant presque jamais renseigné à cette période. Lot par
lot, le minimum est atteint en **2017-08 avec une couverture de 0,73 %**, pour un taux de conformité
toujours égal à 1,00.

Cette page vérifie aussi un choix de la partie 2 : `VAL_DISTANCE` détecte **86** enregistrements
depuis l'abaissement de sa borne de 500 à 100 miles, là où elle n'en détectait aucun.

### Page 3 — Anomalies et alertes

- **Table des alertes** : 156 lignes, 25 encore ouvertes, mise en forme conditionnelle par sévérité.
- **Graphique combiné** : colonnes empilées des anomalies signalées par lot (critique / avertissement)
  et courbe du volume d'enregistrements sur un axe secondaire.
- **Segment** sur `incident_id`.

Le visuel combiné a été préféré à deux graphiques séparés parce qu'il rend **la corrélation**
visible : en juillet 2020 la courbe de volume s'effondre de 100 471 à 35 229 enregistrements au moment
même où les colonnes d'anomalies culminent. Un seul événement, deux symptômes.

Les chiffres illustrent par ailleurs l'effet de la déduplication. `anomalies.csv` compte
**27 579 évaluations**, dont **6 612 contrôles de schéma, tous sains** (`03` §5 bis) et qui n'ouvrent
donc aucune alerte. Sur les **20 967 évaluations des détecteurs statistiques**, **4 115** sont
signalées (2 321 critiques et 1 794 avertissements), qui se réduisent à **156 alertes** réparties en
**46 incidents** — une compression de 26×.

### Page 4 — Pourquoi le score a-t-il changé ?

La page qui distingue un tableau de bord d'un relevé de chiffres. Un segment sélectionne un lot ; les
barres montrent la contribution de chaque règle à la variation du score, dont la somme égale
exactement la variation observée.

| Lot sélectionné | Variation | Ce que la page révèle |
|---|---|---|
| **2020-07** | **−0,0133** | 91 % proviennent de `COMP_END_LAT` et `COMP_END_LNG`, et non des colonnes météo. Source1 — seule source fournissant les coordonnées de fin — passe de 65 266 à 189 enregistrements, ce qui explique aussi 99,7 % de la chute de volume. |
| **2019-04** | **+0,0141** | 99 % proviennent de `precipitation_in` et `wind_chill_f`, dont la présence passe de 13 % à 96 % et de 33 % à 98 %, dans toutes les sources le même mois et à volume constant. |

**C'est la justification de toute la partie explicabilité.** Les détecteurs avaient correctement
regroupé les signaux de juillet 2020 en un incident unique, mais lui avaient donné la mauvaise cause —
une défaillance météo — parce qu'un détecteur voit des symptômes corrélés sans pouvoir les distinguer
d'un facteur commun. L'attribution nomme la cause. Deux lots, la même page, deux histoires opposées.

## 5. Choix de mise en forme

| Choix | Raison |
|---|---|
| Scores en **pourcentage à 2 décimales** | 0,997849 affiché en décimal à 2 chiffres devient « 1,00 » : le tableau de bord annoncerait des données parfaites |
| **Unités d'affichage : Aucune** sur les cartes | Power BI abrège 7 728 394 en « 8M », détruisant la précision d'un indicateur exigé |
| Titres explicites, jamais automatiques | « Somme de global_score par batch_date » laisse croire qu'un score est additionné |
| Palette de sévérité constante | critique rouge, avertissement orange, info bleu, sur toutes les pages |
| Étiquettes de données sur les barres très inégales | rendre lisible sans déformer l'échelle |

## 6. Deux restitutions, deux questions

Le projet livre deux artefacts visuels, et la séparation entre les deux est délibérée.

| | Question posée | Source | Format |
|---|---|---|---|
| Tableau de bord Power BI | **Que disent les données ?** | `exports/` | `.pbix`, interactif |
| Explorateur de pipeline (`10`) | **Que fait le système, et que produit-il ?** | `exports/`, `results/`, `config/` | page HTML générée |

Le tableau de bord suppose le système connu et en montre le résultat. L'explorateur suppose
l'inverse : il montre les étapes, leurs commandes, leurs artefacts réels et la décision prise à
chacune.

**La règle qui les sépare : l'explorateur ne reproduit aucun visuel du tableau de bord.** Une courbe
du score et un histogramme de volume y figurent uniquement comme repères dans le parcours. Le jour où
les deux se recouvrent, l'un des deux est de trop.

Une différence de garantie mérite d'être signalée, parce qu'elle n'est pas à l'avantage du tableau de
bord : l'explorateur est **généré et déterministe**, donc `make verify` le régénère et le compare
octet pour octet à ce que contiennent les exports — une page périmée devient un contrôle en échec. Le
`.pbix` est construit à la main et n'offre pas cette garantie : il peut vieillir sans que rien ne le
signale. C'est une limite du format, pas un oubli.

## 7. Captures d'écran

Dans `dashboard/` : `page1_overview.png`, `page2_rules.png`, `page3_alerts.png`,
`page4_explainability.png`. Le fichier source est `dashboard/dq_observability.pbix`.

Ces captures sont également intégrées à l'explorateur (`10`), ce qui permet de poursuivre une
présentation si Power BI refuse de s'ouvrir.

## 8. Limites

1. **Actualisation manuelle.** Le rapport lit des CSV ; il n'y a ni passerelle ni actualisation
   planifiée. En production, les métriques iraient dans une base interrogée directement.
2. **Dépendance au chemin.** Le chemin UNC vers WSL est codé dans la source Power Query : il faut le
   modifier sur une autre machine.
3. **Le tableau de bord ne montre pas la couverture des règles par lot** autrement que par filtrage
   manuel dans le segment ; un petit multiple par année serait plus direct.
4. **L'explicabilité porte sur la variation entre deux lots consécutifs**, pas sur l'écart à une
   référence. Expliquer « pourquoi ce lot est en dessous de la normale » demanderait une seconde
   décomposition.
5. **L'état de notification n'est pas restitué.** Le tableau de bord montre les alertes, pas qui a été
   prévenu ni quand. Le registre existe (`results/notifications/sent.csv`, `03` §7.1) mais n'est pas
   importé : une alerte critique ouverte y apparaît identique, qu'elle ait été notifiée ou non.
6. **Aucun contrôle de fraîcheur.** Rien ne garantit que le `.pbix` ouvert corresponde aux exports
   courants (§6).