# Guide de construction du tableau de bord Power BI

Guide opérationnel pour construire le tableau de bord de la partie 5 à partir des tables de
`exports/`. Le compte rendu de conception se trouve dans `docs/05_dashboard.md` ; ce fichier-ci
explique **comment faire**.

> Power BI Desktop s'exécute sous Windows, les données sont produites dans WSL. L'essentiel des
> difficultés vient de cette frontière : chemin d'accès, encodage et séparateur décimal.

---

## 0. Vérifier les données avant de commencer

Avant de construire quoi que ce soit, s'assurer que les tables sont cohérentes :

```bash
cd ~/dq-observability
make verify
```

Toutes les vérifications doivent passer (`0 failed`). Un échec signale une incohérence réelle —
lots manquants, scores hors bornes, taux de conformité qui ne se recalculent pas — et **construire
un tableau de bord sur des données incohérentes fait perdre plus de temps que de les corriger
d'abord**. Les lignes `skip` sont normales tant qu'une étape n'a pas été exécutée.

## 1. Avant de commencer

### 1.1 Relever le nom de la distribution WSL

Dans PowerShell (Windows) :

```powershell
wsl -l -v
```

Noter le nom exact, par exemple `Ubuntu` ou `Ubuntu-22.04`. Il sert à construire le chemin d'accès.

### 1.2 Vérifier que les tables existent

Dans WSL :

```bash
cd ~/dq-observability
wc -l exports/*.csv
head -1 exports/batch_metrics.csv
head -1 exports/attribute_completeness.csv
head -1 exports/anomalies.csv
head -1 exports/alerts.csv
```

Attendu : `batch_metrics` 88 lignes (87 + en-tête), `rule_results` 4 264, `attribute_completeness`
4 003. **Relever les noms de colonnes exacts** : les formules DAX de ce guide les utilisent, et il
faut les adapter si elles diffèrent.

### 1.3 Chemin d'accès depuis Windows

Deux options.

**Option A — accès direct au système de fichiers WSL (recommandé).** Dans l'explorateur Windows ou
dans la boîte de dialogue de Power BI, saisir :

```
\\wsl.localhost\Ubuntu\home\syrine\dq-observability\exports
```

Sur une version plus ancienne de Windows, utiliser `\\wsl$\Ubuntu\...` à la place. Remplacer
`Ubuntu` par le nom relevé en 1.1 et `syrine` par le nom d'utilisateur WSL.

Avantage : aucune copie, les données sont toujours à jour après un `make pipeline`.

**Option B — copie vers un dossier Windows (solution de repli).** Si Power BI refuse le chemin UNC :

```bash
mkdir -p /mnt/c/Users/<UtilisateurWindows>/dq-exports
cp exports/*.csv /mnt/c/Users/<UtilisateurWindows>/dq-exports/
```

Inconvénient : il faut recopier après chaque exécution du pipeline. Garder la commande sous la main.

---

## 2. Importer les données

### 2.1 Connexion : importer les cinq fichiers séparément

> **Ne pas utiliser « Dossier » puis « Combiner et transformer ».** Cette option est conçue pour un
> dossier dont tous les fichiers partagent le **même schéma** (douze exports mensuels identiques, par
> exemple) : elle les empile en une seule table. Nos cinq CSV ont cinq schémas différents, et la
> combinaison empilerait les lignes de `rule_results` sur celles de `batch_metrics`. Power BI y
> inclurait en outre le fichier `.gitkeep`, qui n'est pas un CSV.

Pour le **premier** fichier :

1. **Accueil → Obtenir les données → Texte/CSV**
2. Coller le chemin complet, par exemple
   `\\wsl.localhost\Ubuntu\home\syrine\dq-observability\exports\batch_metrics.csv`
3. Cliquer sur **Transformer les données** — surtout pas *Charger* : les types doivent être corrigés
   avant le chargement.

Pour les **suivants**, rester dans l'éditeur Power Query et utiliser
**Accueil → Nouvelle source → Texte/CSV**. Renommer chaque requête du nom de sa table
(clic droit → Renommer). Ne cliquer sur **Fermer et appliquer** qu'une fois toutes les requêtes
importées et typées.

Six fichiers au total : `batch_metrics.csv`, `rule_results.csv`, `attribute_completeness.csv`,
`anomalies.csv`, `alerts.csv` et `score_contributions.csv` (ce dernier produit par `make explain`,
nécessaire à la page 4). Le fichier `.gitkeep` n'est pas un CSV et ne doit pas être importé.

### 2.2 Le piège du type de `batch_id`

**À vérifier en premier, dans les cinq requêtes.** Power BI interprète `2016-03` comme une **date**
(1er mars 2016) et non comme du texte. Or `batch_id` est la clé qui relie les cinq tables : devenu
une date, il ne correspond plus, et son affichage devient ambigu entre les conventions française et
américaine.

Cliquer sur l'étape **« Type modifié »** et corriger dans la barre de formule :

```
{"batch_id", type date}     ->     {"batch_id", type text}
```

Dans la table `alerts`, deux colonnes supplémentaires contiennent des identifiants de lot et
subissent le même sort : **`first_seen` et `last_seen`**, à passer elles aussi en `type text`.

L'étape lit le résultat de « En-têtes promus », donc corriger le type déclaré relit le texte
d'origine : rien n'est perdu.

### 2.3 Le piège du séparateur décimal

**C'est l'erreur la plus fréquente et la plus silencieuse.** Les CSV utilisent le point décimal
(`0.9786`). Si Windows est configuré en français, Power BI peut interpréter `0.9786` comme un texte,
ou pire comme `9786`.

**Méthode rapide (recommandée)** : afficher la barre de formule (**Affichage → Barre de formule**),
cliquer sur l'étape **« Type modifié »** et ajouter `, "en-US"` comme troisième argument :

```
= Table.TransformColumnTypes(#"En-têtes promus", {{"batch_id", type text}, ...}, "en-US")
```

Cela applique les paramètres régionaux à **toutes les colonnes de l'étape en une fois**. Si une
colonne décimale a été devinée en `type text`, corriger son entrée en `type number` dans la même
formule.

**Méthode manuelle**, colonne par colonne :

1. Clic droit sur l'en-tête → **Modifier le type** → **Utiliser les paramètres régionaux…**
2. Type de données : **Nombre décimal**
3. Paramètres régionaux : **Anglais (États-Unis)**

Colonnes décimales, par table :

| Table | Colonnes en **Nombre décimal** |
|---|---|
| `batch_metrics` | `global_score`, `score_completeness`, `score_validity`, `score_uniqueness`, `score_consistency`, `score_conformity`, `seconds`, `peak_rss_mb` |
| `rule_results` | `conformity_rate`, `coverage` |
| `attribute_completeness` | `completeness_rate` |
| `anomalies` | `observed`, `expected`, `score` |
| `alerts` | aucune |

Toutes les colonnes de comptage (`row_count`, `*_count`, `records_affected_*`, `rules_failing`,
`batches`, `year`, `month`) sont des **Nombres entiers** : aucun paramètre régional n'est requis.

**Contrôle immédiat** : `global_score` doit être compris entre 0,96 et 1,00. Si l'on voit 9786 ou
0, le type est mal appliqué.

### 2.4 Encodage

Si des accents apparaissent mal dans les messages d'alerte : dans Power Query, **Source** →
**Origine du fichier** → **65001 : Unicode (UTF-8)**.

### 2.5 Ajouter une colonne de date

`batch_id` est au format `2022-06`, donc du texte. Power BI a besoin d'une vraie date pour trier
chronologiquement et afficher un axe temporel correct.

Dans Power Query, sur la table `batch_metrics` → **Ajouter une colonne** → **Colonne
personnalisée** :

```
= #date([year], [month], 1)
```

Nommer la colonne `batch_date` et lui donner le type **Date**.

**Vérifier impérativement que la colonne est bien de type `Date`** et non `Texte`. Power Query ne
l'applique pas toujours automatiquement.

> **Symptôme d'une colonne restée en texte** : un tableau trié par `batch_date` décroissant commence
> par `9/1/2022`, `9/1/2021`, `9/1/2020`, … puis `8/1/2022`. C'est un tri **alphabétique** : la chaîne
> `"9/1/…"` passe avant `"8/1/…"`, et `"12/1/2022"` se retrouve classée près de `"1…"`. Une vraie
> colonne `Date` triée décroissant commencerait par `01/03/2023`.
>
> **Conséquence moins visible** : toute mesure utilisant `MAX(batch_metrics[batch_date])` renvoie
> alors le maximum *alphabétique*, soit `"9/1/2022"`. La carte « Score dernier lot » affiche le score
> de septembre 2022 (0,9975) au lieu de celui de mars 2023 (0,997849) — une valeur plausible, donc
> indétectable sans contrôle.
>
> **Contrôle** : poser un tableau avec `batch_date` et `global_score`, trier par date décroissante.
> La première ligne doit être `01/03/2023` / `0,997849`.

---

## 3. Modèle de données

Un schéma en étoile avec `batch_metrics` au centre : c'est la seule table à une ligne par lot, donc
elle joue le rôle de dimension temporelle pour toutes les autres.

```
                         batch_metrics  (87 lignes, côté 1)
                                 |
        +----------------+-------+-------+----------------+
        |                |               |                |
  rule_results   attribute_completeness  anomalies      alerts
   (4 263)             (4 002)                        
        |
 score_contributions
```

### 3.1 Vérifier les relations (Power BI les crée souvent seul)

À l'ouverture de la **vue Modèle**, Power BI a généralement déjà détecté les relations, les noms de
colonnes `batch_id` étant identiques. **Les vérifier plutôt que les recréer** :
**Accueil → Gérer les relations**.

| Propriété | Valeur attendue |
|---|---|
| Colonnes jointes | `<table>[batch_id]` → `batch_metrics[batch_id]` |
| Cardinalité | **plusieurs à un** (`*` → `1`), `batch_metrics` du côté **1** |
| Sens du filtre croisé | **Unique** (la flèche pointe vers le côté `*`) |
| État | **Actif** |

> **Piège à contrôler explicitement.** `attribute_completeness` possède elle aussi une colonne
> `row_count`, comme `batch_metrics`. Si la détection automatique s'est appuyée sur `row_count` au
> lieu de `batch_id`, la relation joint 87 lots par leur nombre de lignes : un non-sens parfaitement
> invisible dans le diagramme. Vérifier le nom de colonne de chaque relation dans la liste.

Si une relation est fausse, la supprimer et la recréer en glissant `batch_metrics[batch_id]` sur la
colonne `batch_id` de l'autre table.

### 3.2 Table de dimension des règles (facultatif mais utile)

Pour filtrer par dimension et par sévérité sans dépendre de `rule_results` :

Accueil → **Entrer des données**, ou plus simplement dans Power Query : dupliquer `rule_results`,
ne garder que `rule_id`, `dimension`, `severity`, puis **Supprimer les doublons**. Nommer la table
`dim_rule` et la relier à `rule_results[rule_id]` en 1:*.

---

## 4. Mesures DAX

### 4.0 Créer la table de mesures

Trois boutons voisins font trois choses différentes, et les confondre produit une erreur peu
explicite :

| Bouton | Crée | Attend |
|---|---|---|
| **Nouvelle table** | une table | une expression **de table** |
| **Nouvelle mesure** | une mesure | une expression **scalaire** ← c'est celui-ci |
| **Nouvelle colonne** | une colonne | une valeur par ligne |

Saisir `_Mesures = SUM(batch_metrics[row_count])` dans **Nouvelle table** échoue avec
« L'expression spécifiée dans la requête n'est pas une expression de table valide » : `SUM` renvoie
un nombre, pas une table.

La table de mesures doit être **vide** ; les mesures se créent ensuite à l'intérieur.

1. **Accueil → Entrer des données**. Ne rien saisir dans la grille.
2. Nommer la table `_Mesures`, puis **Charger**.
3. Sélectionner `_Mesures` dans le volet *Données*, puis
   **Outils de table → Nouvelle mesure**, et coller une mesure à la fois.
4. Une fois les mesures créées, masquer la colonne vide : clic droit sur `Column1` → **Masquer**.

> **Règle de contrôle avant de valider une formule** : lire le nom situé à gauche du `=`.
> S'il s'agit de `_Mesures`, c'est la **table** que l'on est en train de redéfinir — annuler.
> Il doit s'agir du nom de la **mesure**. *Nouvelle table* et *Nouvelle mesure* sont voisins dans le
> ruban, d'où la confusion fréquente.

> Les mesures peuvent aussi vivre sur n'importe quelle table existante — le résultat est identique.
> `_Mesures` ne sert qu'à les regrouper plutôt qu'à les mêler aux vraies colonnes.

**Contrôle après la première mesure** : poser `Total enregistrements` sur le canevas dans un visuel
**Carte**. Il doit afficher **7 728 394**. Si c'est le cas, toute la chaîne fonctionne — import,
types, relations, mesure — et le reste n'est que répétition.

> **Ne jamais placer un effectif et un taux sur le même axe.** `Total enregistrements` (7,7 millions)
> et `Score global pondéré` (0,98) sur un même graphique rendent le second invisible. Les indicateurs
> vont dans des **cartes séparées** ; si deux échelles doivent coexister, utiliser l'**axe Y
> secondaire** d'un graphique combiné.


### 4.1 Indicateurs principaux

```dax
Total enregistrements = SUM(batch_metrics[row_count])
```

```dax
Score global pondéré =
DIVIDE(
    SUMX(batch_metrics, batch_metrics[global_score] * batch_metrics[row_count]),
    SUM(batch_metrics[row_count])
)
```

> **Pourquoi pondérer ?** Une moyenne simple donnerait au lot de janvier 2016 (**7 enregistrements**)
> le même poids qu'à avril 2022 (**196 687**). Le score affiché doit refléter la qualité des
> *données*, pas la moyenne des lots. Ce choix est à justifier dans `docs/05`.

```dax
Score dernier lot =
VAR DernierLot = CALCULATE(MAX(batch_metrics[batch_date]), ALLSELECTED(batch_metrics))
RETURN CALCULATE(MAX(batch_metrics[global_score]), batch_metrics[batch_date] = DernierLot)
```

```dax
Nombre de lots = DISTINCTCOUNT(batch_metrics[batch_id])
```

### 4.2 Erreurs et conformité

```dax
Total erreurs = SUM(rule_results[failed_count])
```

```dax
Taux de conformité moyen =
DIVIDE(
    SUM(rule_results[evaluated_count]) - SUM(rule_results[failed_count]),
    SUM(rule_results[evaluated_count])
)
```

```dax
Règles en échec = CALCULATE(DISTINCTCOUNT(rule_results[rule_id]), rule_results[failed_count] > 0)
```

### 4.3 Alertes

```dax
Alertes ouvertes = CALCULATE(COUNTROWS(alerts), alerts[still_open] = TRUE())
```

```dax
Alertes critiques = CALCULATE(COUNTROWS(alerts), alerts[severity] = "critical")
```

> **À vérifier.** Power Query importe souvent `still_open` en **texte** (`"True"` / `"False"`) et non
> en booléen. Dans ce cas, soit retyper la colonne en *Vrai/Faux* dans Power Query, soit écrire
> `alerts[still_open] = "True"`.
>
> **Valeur de contrôle : 25 alertes ouvertes sur 156.** Vérifiable directement :
> `awk -F, '{print $NF}' exports/alerts.csv | sort | uniq -c`. Un résultat de 0 ou de 156 signale un
> problème de type, pas de données.

### 4.4 Variation du score (pour l'explicabilité)

```dax
Variation du score =
VAR LotCourant = SELECTEDVALUE(batch_metrics[batch_date])
VAR ScoreCourant = SELECTEDVALUE(batch_metrics[global_score])
VAR ScorePrecedent =
    CALCULATE(
        MAX(batch_metrics[global_score]),
        FILTER(ALL(batch_metrics), batch_metrics[batch_date] = EDATE(LotCourant, -1))
    )
RETURN ScoreCourant - ScorePrecedent
```

---

## 4.5 Noms des visuels dans Power BI en français

Les noms de l'interface ne sont pas ceux auxquels on s'attend. Deux conventions à retenir :

| Ce que l'on cherche | Nom exact dans Power BI |
|---|---|
| Barres **horizontales** | **Graphique à barres groupées** |
| Barres **verticales** | **Histogramme groupé** |
| Un seul grand nombre | **Carte** |
| Courbe | **Graphique en courbes** |

- *barres* = horizontal, *histogramme* = vertical.
- **Ne pas confondre `Carte` et `KPI`.** Le visuel *KPI* exige un champ **Valeur** *et* un champ
  **Axe de tendance** : avec une seule mesure, il affiche l'erreur « Des champs pour les axes Valeur
  et Tendance sont nécessaires » et reste vide. Pour un indicateur simple, c'est **Carte**.
- **Éviter « Graphique à barres empilées 100 % »** : il normalise chaque barre à 100 % d'elle-même,
  si bien que toutes les barres paraissent identiques quelles que soient les valeurs.

## 5. Les pages

### Page 1 — Vue d'ensemble (lisible en 10 secondes)

L'exigence du sujet est qu'« un utilisateur comprenne rapidement l'état des données ». Une seule
question doit trouver sa réponse sans défilement : **est-ce que mes données vont bien ?**

**Bandeau supérieur — 4 cartes**

| Visuel | Mesure |
|---|---|
| Carte | `Total enregistrements` → 7 728 394 |
| Carte | `Score dernier lot` (format pourcentage, 2 décimales) |
| Carte | `Alertes ouvertes` |
| Carte | `Nombre de lots` → 87 |

Mise en forme conditionnelle sur la carte de score : rouge < 0,97, orange 0,97–0,99, vert > 0,99.

**Centre — graphique en courbes : évolution de la qualité**

- Axe X : `batch_metrics[batch_date]`
- Axe Y : `global_score`, **plage 0,96 à 1,00** (sinon l'échelle 0–1 écrase toute la variation)
- C'est le visuel central : il montre les quatre régimes de qualité et le creux de juillet 2020.

**Bas gauche — complétude par attribut**

- **Graphique à barres groupées**, table `attribute_completeness`
- Axe Y : `column`, Axe X : `completeness_rate`
- Trier par `completeness_rate` **croissant** : les colonnes les plus incomplètes apparaissent en
  haut. `end_lat` et `end_lng` doivent s'y trouver, autour de 56 %.
- Limiter aux 15 premières (`Filtres` → `N premiers`)

**Bas droite — erreurs par catégorie**

- **Graphique à barres groupées**, table `rule_results`
- Axe Y : `dimension`, Axe X : `Total erreurs`
- **Passer l'axe en échelle logarithmique** : *Format → Axe X → Échelle → Log*. Les dimensions
  diffèrent de quatre ordres de grandeur (complétude 11 706 659 contre validité 634) ; sur une échelle
  linéaire, une seule barre est visible et les quatre autres paraissent nulles.

### Page 2 — Détail par règle

**Matrice**

- *Lignes* : `dimension` **puis** `rule_id` (deux niveaux)
- *Valeurs* : `Somme de failed_count`, puis les **mesures** `Taux de conformité moyen` et `Couverture`
- Mise en forme conditionnelle → **barres de données** sur `failed_count`

> **Afficher les deux niveaux** : la matrice s'ouvre repliée. Dans sa barre d'outils, utiliser
> **« Développer tout le niveau suivant » (⇊)**, qui imbrique les règles sous leur dimension.
> Ne pas confondre avec **« Accéder au prochain niveau »**, qui *remplace* le niveau et fait perdre
> le regroupement par dimension.

> **Ne jamais poser `conformity_rate` ou `coverage` bruts dans les valeurs** : Power BI les
> additionne. Un total de `96,53` pour un taux de conformité est la somme d'une centaine de ratios.
> Utiliser les mesures ci-dessous, qui restent justes à tous les niveaux d'agrégation.

```dax
Couverture = AVERAGE(rule_results[coverage])
```

> **Pourquoi `AVERAGE` et non un recalcul ?** Recalculer
> `SUM(evaluated_count) / SUM(batch_row_count)` donne **2,09** pour la dimension *Conformité* :
> la règle `CONF_BOOLEANS` contrôle 13 colonnes par ligne, donc son `evaluated_count` vaut 13 fois
> la taille du lot. La colonne `coverage` écrite par le pipeline tient déjà compte de ce facteur.
> Règle générale : recalculer un taux à partir de ses comptages — **sauf** lorsque la valeur stockée
> encode une information que les comptages ne portent pas, comme ici.

**Table des règles à faible couverture** — le visuel le plus instructif de la page

- Colonnes : `rule_id`, `Couverture`, `Taux de conformité moyen`, `Somme de evaluated_count`
- Tri sur `Couverture` **croissant**
- `Filtres` → `N premiers` → **10 inférieurs** sur `Couverture`

Elle fait apparaître les règles qui annoncent une conformité parfaite en n'évaluant presque rien :
`CONS_WIND_CHILL` descend à **0,008** sur le lot 2017-06 (voir `02_quality_rules.md` §4.2).

> Si cette table n'affiche qu'une poignée de lignes, c'est un **filtrage croisé** : une sélection
> dans la matrice filtre la table. Cliquer dans une zone vide pour l'annuler, ou désactiver le lien
> via *Format → Modifier les interactions → Aucune*.

**Segments** : `dimension`, `severity`, `batch_date`.

**Format** : afficher `Taux de conformité moyen` avec **6 décimales** — à 4, une règle comptant
4 erreurs s'affiche `1,0000` et paraît parfaite.

### Page 3 — Anomalies et alertes

- **Table des alertes** : `batch_id`, `severity`, `source_detector`, `column`, `message`,
  `first_seen`, `last_seen`, `still_open`
  - Mise en forme conditionnelle sur `severity` : critical rouge, warning orange, info bleu
  - Trier par `first_seen` décroissant
- **Graphique en courbes** : volume par lot (`row_count`) avec les points d'anomalie en évidence —
  montre le creux de juillet 2020 (**panne de Source1**, voir page 4, et non une défaillance météo)
- **Histogramme empilé** : nombre d'anomalies par `detector` et par `severity`
- **Segment** sur `incident_id` pour voir les détecteurs liés à un même incident

### Page 4 — Pourquoi le score a-t-il changé ? (explicabilité)

Alimentée par `exports/score_contributions.csv` (produit par `make explain` : 4 214 lignes,
86 transitions × 49 règles). Trier sur la colonne `rank`, **pas** sur l'ordre des lignes : Power BI
ignore l'ordre physique d'un CSV.

La colonne `column` est vide pour les règles de type `expression` (contrôles de cohérence portant sur
plusieurs colonnes) : afficher `rule_id` dans ce cas.

- **Segment** : sélection d'un lot
- **Graphique en barres** : `rule_id` en axe, `contribution_to_score_change` en valeur, trié
- **Carte** : `Variation du score` pour le lot sélectionné
- Texte explicatif : « le score a baissé de X, dont Y% imputables à la règle Z »

C'est la page qui distingue un tableau de bord d'un relevé de chiffres. Deux cas à montrer en
démonstration :

| Lot | Variation | Ce que la décomposition révèle |
|---|---|---|
| **2020-07** | −0,0133 | **91 % provient de `COMP_END_LAT` et `COMP_END_LNG`**, pas des colonnes météo. Source1 — seule source fournissant les coordonnées de fin — passe de 65 266 à 189 enregistrements. C'est une **panne de Source1**, qui explique aussi 99,7 % de la chute de volume. Les détecteurs avaient regroupé les symptômes ; l'attribution nomme la cause. |
| **2019-04** | +0,0141 | 99 % provient de `precipitation_in` et `wind_chill_f` passant de 13 % à 96 % et de 33 % à 98 % de présence, dans toutes les sources le même mois, à volume constant. Ce n'est pas une amélioration des sources mais un changement de traitement en amont. |

---

## 6. Mise en forme

- **Palette cohérente par sévérité** sur toutes les pages : critical `#C00000`, warning `#E8A33D`,
  info `#2E75B6`, normal `#4EA72E`
- **Titres explicites** : « Évolution du score de qualité (87 lots mensuels) », pas « global_score »
- **Formats** : scores en **pourcentage** à 2 décimales, volumes avec séparateur de milliers.
  Sur les cartes, régler *Unités d'affichage* sur **Aucune** : par défaut Power BI abrège
  7 728 394 en « 8M », ce qui détruit la précision d'un des six indicateurs exigés par le sujet.
- **Piège d'arrondi sur les scores.** Un score de 0,997849 affiché en décimal à 2 chiffres devient
  « 1,00 » : le tableau de bord annonce alors des données parfaites. En pourcentage à 2 décimales il
  affiche **99,78 %**. Sur une grandeur confinée entre 0,96 et 1,00, l'arrondi par défaut supprime
  tout le signal.
- **Ne jamais laisser un titre automatique** du type « Somme de global_score par batch_date » :
  outre son manque de clarté, « Somme de » laisse croire qu'un score est additionné. Renommer via
  *Format → Titre → Texte*, et régler l'agrégation sur **Ne pas résumer**.
- **Info-bulles** : ajouter `row_count` en info-bulle du graphique d'évolution, pour que le creux de
  juillet 2020 montre à la fois le score et le volume
- Pas plus de 6 visuels par page

---

## 7. Après une nouvelle exécution du pipeline

```bash
make pipeline     # ou make detect
# option B uniquement :
cp exports/*.csv /mnt/c/Users/<UtilisateurWindows>/dq-exports/
```

Dans Power BI : **Accueil → Actualiser**. Si des colonnes ont été ajoutées aux CSV, Power Query
signale une étape à mettre à jour : ouvrir **Transformer les données** et corriger l'étape
« Type modifié ».

---

## 8. Livrables

```bash
# captures d'écran à placer dans dashboard/
dashboard/page1_overview.png
dashboard/page2_rules.png
dashboard/page3_alerts.png
dashboard/page4_explainability.png
```

- Enregistrer le fichier sous `dashboard/dq_observability.pbix`
- **Attention à la taille** : si le `.pbix` dépasse 50 Mo, ne pas le versionner ; exporter en PDF
  (`Fichier → Exporter → PDF`) et committer celui-ci à la place
- Reporter les captures et les choix de conception dans `docs/05_dashboard.md`

---

## 9. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| Scores affichés à 9786 ou 0 | Séparateur décimal | Section 2.3 : retyper avec les paramètres régionaux anglais |
| Axe temporel en désordre | `batch_id` trié comme du texte | Section 2.5 : créer `batch_date` |
| Power BI ne voit pas `\\wsl.localhost\…` | WSL arrêté, ou Windows trop ancien | Lancer `wsl` dans un terminal pour le démarrer, ou passer à l'option B |
| Relation « plusieurs à plusieurs » proposée | doublons de `batch_id` dans `batch_metrics` | Bug du pipeline : vérifier avec `cut -d, -f1 exports/batch_metrics.csv \| sort \| uniq -d` |
| Courbe du score quasi plate | Axe Y de 0 à 1 | Fixer la plage de l'axe Y à 0,96–1,00 |
| Toutes les barres de même longueur | « Barres empilées 100 % » au lieu de « barres groupées » | Changer le type de visuel (§4.5) |
| Visuel vide, « axes Valeur et Tendance » | Visuel *KPI* au lieu de *Carte* | Changer le type de visuel (§4.5) |
| Tri des dates en 9/1, 8/1, 7/1… | `batch_date` restée en texte | Section 2.5 : la typer en **Date** |
| « Score dernier lot » affiche un mois faux | idem — `MAX` sur du texte | Section 2.5 |
| Accents mal affichés | Encodage | Section 2.4 : forcer UTF-8 |
| Table vide après actualisation | Fichier recréé, chemin perdu | Transformer les données → Source → re-sélectionner le dossier |
| `still_open` ne filtre pas | Colonne importée en texte | Utiliser `= "True"` au lieu de `= TRUE()` |

---

## 10. Ordre de construction conseillé

Si le temps manque, suivre cet ordre : les six premiers points couvrent les exigences du sujet.

1. Import + correction des types (sections 2.2, 2.3 et 2.5) — **ne rien faire avant**
2. Relations (section 3.1)
3. Mesures de base (section 4.1)
4. Page 1, bandeau de cartes
5. Page 1, courbe d'évolution — le visuel le plus important
6. Page 1, complétude par attribut et erreurs par catégorie
7. Page 3, alertes et anomalies
8. Page 2, détail par règle
9. Page 4, explicabilité — c'est le visuel qui distingue le projet
10. Mise en forme, info-bulles, captures d'écran