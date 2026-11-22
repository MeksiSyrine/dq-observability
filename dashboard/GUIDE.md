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

### 2.1 Connexion

Power BI Desktop → **Obtenir les données** → **Dossier** → coller le chemin de 1.3 → **Combiner et
transformer**.

L'option « Dossier » importe les cinq CSV d'un coup. Si elle pose problème, importer chaque fichier
séparément avec **Obtenir les données → Texte/CSV**.

### 2.2 Le piège du séparateur décimal

**C'est l'erreur la plus fréquente et la plus silencieuse.** Les CSV utilisent le point décimal
(`0.9786`). Si Windows est configuré en français, Power BI peut interpréter `0.9786` comme un texte,
ou pire comme `9786`.

Dans l'éditeur Power Query, pour **chaque colonne numérique** :

1. Clic droit sur l'en-tête → **Modifier le type** → **Utiliser les paramètres régionaux…**
2. Type de données : **Nombre décimal**
3. Paramètres régionaux : **Anglais (États-Unis)**

Colonnes concernées : `global_score`, `score_*`, `conformity_rate`, `coverage`, `observed`,
`expected`, `score`, `seconds`, `peak_rss_mb`, et tous les taux.

**Contrôle immédiat** : `global_score` doit être compris entre 0,96 et 1,00. Si l'on voit 9786 ou
0, le type est mal appliqué.

### 2.3 Encodage

Si des accents apparaissent mal dans les messages d'alerte : dans Power Query, **Source** →
**Origine du fichier** → **65001 : Unicode (UTF-8)**.

### 2.4 Ajouter une colonne de date

`batch_id` est au format `2022-06`, donc du texte. Power BI a besoin d'une vraie date pour trier
chronologiquement et afficher un axe temporel correct.

Dans Power Query, sur la table `batch_metrics` → **Ajouter une colonne** → **Colonne
personnalisée** :

```
= #date([year], [month], 1)
```

Nommer la colonne `batch_date` et lui donner le type **Date**.

> Sans cette colonne, l'axe des abscisses trie `2016-10`, `2016-11`, `2016-12`, `2016-01`… en ordre
> alphabétique. Le graphique d'évolution est alors faux tout en paraissant correct.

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

### 3.1 Créer les relations

Vue **Modèle** → glisser `batch_metrics[batch_id]` vers `batch_id` de chaque autre table.

Pour chaque relation, vérifier :

| Propriété | Valeur |
|---|---|
| Cardinalité | **Un à plusieurs (1:*)** |
| Direction du filtre croisé | **Unique** |
| Activer cette relation | oui |

`batch_metrics` doit être du côté « 1 ». Si Power BI propose « plusieurs à plusieurs », c'est que
`batch_metrics` contient des doublons de `batch_id` — ce qui signalerait un bug du pipeline.

### 3.2 Table de dimension des règles (facultatif mais utile)

Pour filtrer par dimension et par sévérité sans dépendre de `rule_results` :

Accueil → **Entrer des données**, ou plus simplement dans Power Query : dupliquer `rule_results`,
ne garder que `rule_id`, `dimension`, `severity`, puis **Supprimer les doublons**. Nommer la table
`dim_rule` et la relier à `rule_results[rule_id]` en 1:*.

---

## 4. Mesures DAX

Créer une table de mesures : **Entrer des données** → table vide nommée `_Mesures` → y créer
toutes les mesures. Cela les regroupe au lieu de les disperser.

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

> Adapter `TRUE()` selon ce que contient la colonne : si Power BI l'a importée en texte, écrire
> `alerts[still_open] = "True"`.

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

- Barres horizontales, table `attribute_completeness`
- Axe Y : nom de la colonne, Axe X : taux d'absence
- Trier par taux décroissant, limiter aux 15 premiers (`Filtres` → `N premiers`)

**Bas droite — erreurs par catégorie**

- Histogramme, table `rule_results`
- Axe X : `dimension`, Axe Y : `Total erreurs`

### Page 2 — Détail par règle

- **Matrice** : lignes `dimension` puis `rule_id`, colonnes vides, valeurs `failed_count`,
  `conformity_rate`, `coverage`
- Mise en forme conditionnelle par barres de données sur `failed_count`
- **Segments** (slicers) : `dimension`, `severity`, `batch_date`
- Un visuel **jauge** sur `coverage` avec seuil à 0,5 : il rend visibles les règles qui
  n'évaluent presque rien (`CONS_WIND_CHILL` à 0,8 % sur 2017-06)

### Page 3 — Anomalies et alertes

- **Table des alertes** : `batch_id`, `severity`, `source_detector`, `column`, `message`,
  `first_seen`, `last_seen`, `still_open`
  - Mise en forme conditionnelle sur `severity` : critical rouge, warning orange, info bleu
  - Trier par `first_seen` décroissant
- **Graphique en courbes** : volume par lot (`row_count`) avec les points d'anomalie en évidence —
  montre le creux de juillet 2020
- **Histogramme empilé** : nombre d'anomalies par `detector` et par `severity`
- **Segment** sur `incident_id` pour voir les détecteurs liés à un même incident

### Page 4 — Pourquoi le score a-t-il changé ? (explicabilité)

Alimentée par `exports/score_contributions.csv`. **Ce fichier n'existe qu'après l'exécution de la
décomposition du score** ; si Power BI ne le trouve pas, construire d'abord les pages 1 à 3 et
ajouter celle-ci ensuite — l'actualisation récupérera le fichier dès qu'il sera présent.

- **Segment** : sélection d'un lot
- **Graphique en barres** : `rule_id` en axe, `contribution_to_score_change` en valeur, trié
- **Carte** : `Variation du score` pour le lot sélectionné
- Texte explicatif : « le score a baissé de X, dont Y% imputables à la règle Z »

C'est la page qui distingue un tableau de bord d'un relevé de chiffres : tester avec **2020-07**
(le creux) et **2019-04** (le saut de régime).

---

## 6. Mise en forme

- **Palette cohérente par sévérité** sur toutes les pages : critical `#C00000`, warning `#E8A33D`,
  info `#2E75B6`, normal `#4EA72E`
- **Titres explicites** : « Évolution du score de qualité (87 lots mensuels) », pas « global_score »
- **Formats** : scores en pourcentage à 2 décimales, volumes avec séparateur de milliers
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
| Scores affichés à 9786 ou 0 | Séparateur décimal | Section 2.2 : retyper avec les paramètres régionaux anglais |
| Axe temporel en désordre | `batch_id` trié comme du texte | Section 2.4 : créer `batch_date` |
| Power BI ne voit pas `\\wsl.localhost\…` | WSL arrêté, ou Windows trop ancien | Lancer `wsl` dans un terminal pour le démarrer, ou passer à l'option B |
| Relation « plusieurs à plusieurs » proposée | doublons de `batch_id` dans `batch_metrics` | Bug du pipeline : vérifier avec `cut -d, -f1 exports/batch_metrics.csv \| sort \| uniq -d` |
| Courbe du score quasi plate | Axe Y de 0 à 1 | Fixer la plage de l'axe Y à 0,96–1,00 |
| Accents mal affichés | Encodage | Section 2.3 : forcer UTF-8 |
| Table vide après actualisation | Fichier recréé, chemin perdu | Transformer les données → Source → re-sélectionner le dossier |
| `still_open` ne filtre pas | Colonne importée en texte | Utiliser `= "True"` au lieu de `= TRUE()` |

---

## 10. Ordre de construction conseillé

Si le temps manque, suivre cet ordre : les six premiers points couvrent les exigences du sujet.

1. Import + correction des types (sections 2.2 et 2.4) — **ne rien faire avant**
2. Relations (section 3.1)
3. Mesures de base (section 4.1)
4. Page 1, bandeau de cartes
5. Page 1, courbe d'évolution — le visuel le plus important
6. Page 1, complétude par attribut et erreurs par catégorie
7. Page 3, alertes et anomalies
8. Page 2, détail par règle
9. Page 4, explicabilité — c'est le visuel qui distingue le projet
10. Mise en forme, info-bulles, captures d'écran
