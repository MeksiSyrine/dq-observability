# 02 — Partie 2 : Règles de qualité des données

## 1. Principe

Les règles sont **déclarées dans `config/rules.yml`**, pas écrites en code. Ajouter un contrôle revient à
ajouter une entrée YAML ; le catalogue sert en même temps de documentation de ce que la plateforme
surveille. Un moteur générique (`src/rules/engine.py`) lit le catalogue et évalue chaque règle sur un lot.

Chaque règle produit, pour chaque lot :

| Champ | Signification |
|---|---|
| `evaluated_count` | nombre d'enregistrements sur lesquels la règle s'applique réellement |
| `failed_count` | nombre d'enregistrements en erreur |
| `conformity_rate` | `1 − failed_count / evaluated_count` |
| `coverage` | `evaluated_count / nombre de lignes du lot` |
| `dimension`, `severity` | classification de la règle |

Le sujet demande « nombre d'erreurs, taux de conformité et nombre d'enregistrements concernés » : ces
trois mesures correspondent à `failed_count`, `conformity_rate`, et `records_affected` au niveau de la
dimension (section 5).

### Types de règles

Huit types suffisent à couvrir les cinq dimensions :

| Type | Vérifie | Exemple |
|---|---|---|
| `not_null` | valeur présente (ni `NULL`, ni blanc) | `COMP_ID` |
| `unique` | aucune valeur dupliquée | `UNIQ_ID` |
| `unique_row` | aucune ligne entièrement dupliquée | `UNIQ_ROW` |
| `in_set` | valeur appartenant à un ensemble | `VAL_SEVERITY` ∈ {1,2,3,4} |
| `range` | valeur numérique dans un intervalle | `VAL_LAT` ∈ [24 ; 50] |
| `regex` | format respecté (correspondance totale) | `CONF_ZIPCODE` |
| `castable` | conversion vers le type attendu sans perte | `CONF_START_TIME` |
| `expression` | expression Spark SQL booléenne, avec portée optionnelle | `CONS_END_AFTER_START` |

### Performance

Les 43 règles au niveau ligne sont évaluées dans **une seule agrégation large**, et les 2 règles
d'unicité dans une seconde. **Deux jobs Spark par lot**, quel que soit le nombre de règles : ajouter une
règle ne coûte pas un parcours supplémentaire du dataset.

Mesures : 46 272 lignes en 10,1 s (1,2 Go), 129 264 lignes en 15,6 s (1,5 Go).

> Ce qui est découpé dans ce projet, c'est le **temps** — 87 lots traités l'un après l'autre
> (`04`, §5.2) — et non le catalogue. Une passe par règle, ou pire par colonne, serait un défaut de
> conception et non un arbitrage.

## 2. Portée d'évaluation : la décision structurante

**Seules les règles de complétude examinent l'absence.** Toutes les autres dimensions n'évaluent que les
enregistrements dont la valeur est **présente** ; les règles `range` ignorent en plus les valeurs illisibles,
et les règles `expression` respectent leur clause `scope`.

Sans cette règle, une seule valeur de `temperature_f` absente serait comptée en erreur par quatre
dimensions à la fois : complétude (valeur absente), validité (hors intervalle), conformité (conversion
impossible) et cohérence (comparaison avec `wind_chill_f`). Le score pénaliserait quatre fois un défaut
unique, et la complétude cesserait de mesurer ce qu'elle prétend mesurer.

Conséquence symétrique, vérifiée sur les données : `evaluated_count` d'une règle de validité est
exactement égal au nombre de valeurs présentes de sa colonne. Sur le lot 2022-06, `VAL_HUMIDITY` évalue
126 330 lignes et `COMP_HUMIDITY` en compte 2 934 absentes : 126 330 + 2 934 = 129 264, le total du lot.
Cette identité a servi de contrôle de cohérence du moteur.

## 3. Catalogue

49 règles réparties sur les cinq dimensions exigées par le sujet.

| Dimension | Poids | Règles | Ce qui est contrôlé |
|---|---|---|---|
| Complétude | 0,30 | 19 | présence des champs obligatoires et optionnels |
| Validité | 0,25 | 12 | bornes physiques et administratives |
| Unicité | 0,15 | 2 | identifiant et ligne complète |
| Cohérence | 0,15 | 5 | relations entre colonnes |
| Conformité | 0,15 | 11 | formats et types |

### 3.1 Bornes de validité : fixées puis confrontées aux données

Les bornes proviennent de limites physiques ou administratives, **pas de la distribution observée**
(voir `01_profiling.md`, section 7 : l'IQR est inadapté à ce dataset). Elles ont ensuite été confrontées
aux extrêmes relevés lors du profilage :

| Règle | Borne | Extrême observé | Verdict |
|---|---|---|---|
| `VAL_LAT` | [24 ; 50] | 24,55 → 49,00 | aucune violation : le dataset couvre les États-Unis contigus |
| `VAL_LNG` | [−125 ; −66] | −124,62 → −67,11 | idem |
| `VAL_TEMPERATURE` | [−60 ; 135] | −89 → 207 | capture les sentinelles (record américain : −80 / 134 °F) |
| `VAL_PRESSURE` | [20 ; 35] | 0,0 → 58,63 | capture l'absence codée en zéro et la sentinelle haute |
| `VAL_WIND_SPEED` | [0 ; 250] | 0 → 1087 | capture la sentinelle (rafale record ≈ 253 mph) |
| `VAL_VISIBILITY` | [0 ; 100] | 0 → 140 | capture la sentinelle |
| `VAL_DISTANCE` | [0 ; 100] | 0 → 441,75 | borne abaissée de 500 à 100 : voir ci-dessous |

**Une borne décorative, et sa correction.** `VAL_DISTANCE` était initialement bornée à 500 miles.
Comme le maximum observé sur tout le dataset est 441,75 miles, **aucune valeur ne pouvait franchir
cette borne** : la règle ne contrôlait rien. Une borne qu'aucune donnée ne peut atteindre est
décorative. Elle a été ramenée à **100 miles**, un embouteillage de plus de 100 miles n'étant pas
crédible.

Effet mesuré sur le dataset complet : la règle détecte désormais **86 enregistrements**, là où la
borne de 500 n'en détectait aucun. Le nombre d'enregistrements concernés par la dimension *Validité*
passe de **548 à 634**, soit exactement ces 86 — sans recouvrement avec les autres règles de validité.
La règle contrôle enfin quelque chose.

À noter que ces 86 enregistrements ne sont pas des valeurs *sentinelles* comme les 548 précédents :
441 miles est une valeur physiquement représentable, simplement invraisemblable pour un incident
routier ponctuel. La borne relève ici d'un arbitrage de domaine, pas d'une limite physique, et c'est
pour cela qu'elle est écrite dans le catalogue plutôt que dans le code.

### 3.2 Une règle que le profilage ne pouvait pas remplacer

`CONF_ZIPCODE` détecte **150 codes postaux mal formés** sur le lot 2022-06. Le profilage ne pouvait pas
les voir : `zipcode` est une colonne de texte, sa conversion n'échoue jamais, et `unreadable_count`
vaut 0 pour toutes les colonnes du dataset. Seule une expression régulière révèle le défaut. C'est la
justification concrète du type de règle `regex` dans le catalogue.

## 4. Correction du catalogue après confrontation aux données

La première version du catalogue a été testée sur deux lots éloignés dans le temps. Le résultat a
révélé une lacune que seule cette confrontation pouvait montrer.

### 4.1 Le constat

| Lot | Score global (catalogue initial) |
|---|---|
| 2017-06 | 0,9991433 |
| 2022-06 | 0,9990808 |
| **Écart** | **0,0000624** |

Deux lots quasi identiques pour la plateforme. Or les données sous-jacentes n'ont rien de comparable :

| Colonne | Taux d'absence 2017-06 | Taux d'absence 2022-06 |
|---|---|---|
| `wind_chill_f` | **99,20 %** | 3,17 % |
| `precipitation_in` | **89,99 %** | 3,54 % |
| `wind_speed_mph` | 15,19 % | 2,73 % |

Une colonne passe de presque toujours absente à presque toujours présente, et le score de qualité ne
bouge pas de la quatrième décimale.

### 4.2 Les deux causes

**a) Colonnes non couvertes.** Le catalogue initial ne contenait aucune règle de complétude pour
`precipitation_in`, `wind_chill_f`, `end_lat` ni `end_lng` — précisément les quatre colonnes les plus
incomplètes du dataset (28,5 %, 25,9 %, 44,0 % et 44,0 % au global). Ce qui n'est pas déclaré n'est pas
mesuré.

**b) Les règles de validité masquent l'absence.** Sur le lot 2017-06 :

```
VAL_PRECIP   evaluated_count = 4 633   failed_count = 0   conformity_rate = 1,0
```

La règle a évalué **10 % du lot** et annonce une conformité parfaite. C'est exact au regard de la portée
d'évaluation (section 2), et trompeur sans son contexte. D'où l'ajout du champ **`coverage`** à chaque
résultat de règle : un taux de conformité sans son taux de couverture n'est pas une information
exploitable, et toute règle dont la couverture passe sous 0,5 est signalée.

Ce champ a immédiatement révélé un second cas que l'analyse manuelle avait manqué : sur le lot 2017-06,
la règle de cohérence `CONS_WIND_CHILL` n'évalue que **370 enregistrements sur 46 272, soit 0,8 % du
lot**, et annonce une conformité de 1,0. Sa portée exige que `wind_chill_f` et `temperature_f` soient
présents simultanément, condition presque jamais remplie en 2017. Une règle de cohérence qui porte sur
moins de 1 % des données ne garantit rien, et seul le taux de couverture le montre.

Sur l'ensemble des 87 lots, le minimum absolu est atteint par cette même règle au lot **2017-08, avec
une couverture de 0,73 %** et toujours un taux de conformité de 1,00. C'est le cas que l'explorateur
(`10`) affiche en première ligne, puisqu'il trie les règles par couverture croissante.

### 4.3 La correction

Quatre règles de complétude ajoutées (`COMP_END_LAT`, `COMP_END_LNG`, `COMP_PRECIPITATION`,
`COMP_WIND_CHILL`), en sévérité mineure, portant le catalogue à 49 règles. Résultats **mesurés** sur
les deux lots de référence :

| | Catalogue initial | Après correction |
|---|---|---|
| Complétude 2017-06 | 0,99717 | **0,8950** |
| Complétude 2022-06 | 0,99699 | **0,9832** |
| Séparation sur la complétude | 0,00018 | **0,0881** (× 469) |
| Score global 2017-06 | 0,99914 | **0,9685** |
| Score global 2022-06 | 0,99908 | **0,9949** |
| **Séparation sur le score global** | 0,0000625 | **0,0264** (× 422) |

Le pouvoir de discrimination est multiplié par plus de 400, en ajoutant quatre règles et **sans toucher
à la formule**. Le lot 2017-06 est désormais visiblement dégradé (0,9685) sans être anéanti, ce qui est
le comportement recherché.

Les deux colonnes de coordonnées de fin, dont l'absence n'était mesurée par aucune règle, se révèlent
elles aussi instables : **69,4 % d'absence en 2017-06 contre 19,4 % en 2022-06**.

> **Leçon méthodologique.** Un catalogue de règles ne se valide pas en relisant le catalogue. Il se valide
> en le confrontant à deux lots dont on sait qu'ils diffèrent : si le score ne les distingue pas, le
> catalogue est incomplet, même si chaque règle prise isolément est correcte.

## 5. Score de qualité

### 5.1 Formule

```
score_dimension = Σ (poids_sévérité × taux_conformité) / Σ poids_sévérité
score_global    = Σ (poids_dimension × score_dimension)
```

avec `critique = 3`, `majeur = 2`, `mineur = 1`, et des poids de dimension sommant à 1 :
complétude 0,30 · validité 0,25 · unicité 0,15 · cohérence 0,15 · conformité 0,15.

### 5.2 Justification des poids

**Pondération par sévérité.** Un `id` absent rend l'enregistrement inexploitable ; un `wind_chill_f`
absent prive d'une variable météo optionnelle. Les traiter à égalité reviendrait à dire que les deux
défauts ont le même coût.

**Poids des dimensions.** La complétude reçoit le poids le plus fort (0,30) parce que c'est le défaut le
plus fréquent du dataset et celui qui bloque le plus d'analyses en aval : une colonne absente ne peut
être ni corrigée ni contournée. La validité vient ensuite (0,25) : une valeur fausse est plus dangereuse
qu'une valeur mal formatée, car elle se propage silencieusement dans les calculs. Unicité, cohérence et
conformité se partagent le reste à parts égales (0,15) : ce sont des défauts détectables et corrigeables.

Ces poids sont un **choix d'ingénierie, pas une vérité**. Ils sont centralisés dans `config/rules.yml` et
modifiables sans toucher au code, précisément parce qu'ils relèvent d'un arbitrage métier.

### 5.3 Une alternative évaluée puis écartée : le score par enregistrement

Le score moyen par règle a un défaut connu : avec 49 règles dont la plupart valent 1,0, aucune règle
isolée ne peut faire bouger beaucoup le résultat. Une alternative a donc été envisagée :

```
score_dimension = 1 − (enregistrements violant au moins une règle de la dimension) / total
```

Elle présente deux avantages : une amplitude bien plus large, et l'absence de double comptage des
défauts corrélés — sur le lot 2022-06, les quatre règles météo totalisent 10 770 échecs alors qu'elles
touchent vraisemblablement les mêmes ~2 900 enregistrements, issus d'une même station défaillante.

Elle a été **écartée** après calcul sur les données réelles :

```
Complétude 2017-06, score par enregistrement = 1 − 45 902/46 272 = 0,008
```

Une seule colonne de capteur optionnelle, absente à 99 %, ferait chuter la dimension à 0,008. Le score
par enregistrement traite un `wind_chill_f` manquant comme un `id` manquant : il **abandonne la
pondération par sévérité**, qui est exactement ce qui empêche ce comportement.

**Compromis retenu** : le score reste la moyenne pondérée par sévérité, et `records_affected` est
**mesuré et publié** par dimension sans entrer dans le score. Il répond à l'exigence du sujet
(« nombre d'enregistrements concernés ») et indique l'étendue réelle d'un défaut, sans dicter la note.

> **Un score est un rapport, pas une moyenne.** La même propriété réapparaît deux fois ailleurs dans le
> projet : elle impose la pondération par volume dans les mesures DAX du tableau de bord (`05`, §3.1),
> et elle interdit de moyenner les scores des micro-lots dans la vérification streaming, qui additionne
> les compteurs et recalcule (`04`, §6). Trois couches, la même contrainte.

### 5.4 Expliquer une variation du score : attribution par règle

Un score qui baisse sans dire pourquoi n'est pas exploitable. `make explain` produit
`exports/score_contributions.csv` : pour chaque lot et chaque règle, la part de la variation du score
global depuis le lot précédent.

**Une décomposition exacte, pas une approximation.** Le score global est **linéaire** en les taux de
conformité :

```
score_global = Σ_d W_d × Σ_{r ∈ d} w_r × taux_r / S_d          S_d = Σ_{r ∈ d} w_r
contribution_r = W_d × w_r × taux_r / S_d
```

La variation entre deux lots est donc exactement la somme des variations des contributions : pas de
terme d'interaction, pas d'effet d'ordre. Une méthode de type Shapley, indispensable pour un score non
linéaire, n'apporterait rien ici. `S_d` porte sur **toutes** les règles de la dimension, y compris
celles qui n'ont rien évalué (conformité 1,0 par convention), puisque le moteur divise par cette même
somme ; un lot auquel il manquerait une règle est refusé plutôt qu'expliqué faux.

**Vérification sur les 87 lots** (`tests/test_explain.py`) : pour chacune des 86 transitions, la somme
des 49 contributions égale la variation du score recalculé en pleine précision à moins de 10⁻¹², et ce
score, arrondi à 6 décimales, est **identique** à celui que stocke `batch_metrics`. La comparaison ne
peut pas être faite directement à 10⁻¹² contre `batch_metrics`, qui arrondit le score à 6 décimales :
l'écart y est borné par ces deux arrondis (10⁻⁶). Le calcul du score est partagé entre le pipeline et
l'attribution (`rules.engine.score_rates`), pour qu'une différence de formule ne puisse pas masquer une
erreur d'attribution.

**Les deux événements connus, expliqués :**

| Lot | Variation | Règles dominantes | Part |
|---|---|---|---|
| 2020-07 | −0,013267 | `COMP_END_LAT`, `COMP_END_LNG` (présence 65,0 % → 0,5 %) | **91 %** |
| | | 6 règles de complétude météo (−1,2 à −2,5 points chacune) | 9 % |
| 2019-04 | +0,014051 | `COMP_PRECIPITATION` (12,9 % → 96,3 %) | 55,6 % |
| | | `COMP_WIND_CHILL` (32,7 % → 98,2 %) | 43,7 % |

Dans les deux cas, les quatre autres dimensions contribuent pour moins de 0,05 %.

**Ce que l'attribution a révélé.** Une ventilation par `Source` des lots concernés en donne la cause :

- **2020-07 est une panne de Source1**, pas une défaillance météo. Source1 est la seule source qui
  fournit les coordonnées de fin (100 % de présence, 0 % pour Source2 et Source3) ; elle passe de
  65 266 enregistrements en juin à 189 en juillet. La même panne explique la chute de volume et 91 % de
  la baisse du score. Les colonnes météo perdent aussi environ 3 points dans Source2, mais c'est un
  effet secondaire.
- **2019-04 est un changement de l'enrichissement météo**, appliqué à toutes les sources le même mois :
  la présence de `precipitation_in` passe de 12–18 % à 95–97 % dans **chacune** des trois sources,
  dont les volumes ne bougent presque pas. Les données météo sont donc jointes en aval des sources, et
  c'est cette jointure qui a changé.

C'est le résultat central du projet : les détecteurs avaient correctement regroupé les signaux de
juillet 2020 en un incident unique, mais lui avaient donné la **mauvaise cause**. L'erreur n'a pas été
trouvée en relisant du code — elle a été trouvée parce que la décomposition somme *exactement* à la
variation observée, ce qui permet de confronter le récit écrit aux chiffres. Le récit était faux.

**Conséquence pour l'interprétation du score.** Sur données réelles, le score se comporte comme un
**indice de complétude**. Les 11 règles critiques (`id`, `start_time`, coordonnées de départ, leur
format, leur validité, l'unicité de `id`, l'ordre des horodatages) n'échouent dans **aucun** des 87
lots : leur contribution est constante, donc nulle dans toute variation du score. Les règles majeures
représentent 0,04 % du mouvement cumulé du score, les règles mineures 99,96 %.

La pondération par sévérité agit bien sur l'amplitude — elle multiplie la contribution d'une règle par
3 au plus — mais un facteur 3 ne compense pas un écart de volatilité de plusieurs ordres de grandeur :
une règle qui n'échoue jamais ne contribue à aucune variation, **quel que soit son poids**. C'est une
propriété de toute moyenne pondérée, et non un défaut de réglage : la variance du score provient des
termes qui varient. Ainsi, en avril 2019, deux colonnes de sévérité mineure (`precipitation_in`,
`wind_chill_f`) ont déplacé le score de +0,0141, un peu plus que la panne de Source1, la source la plus
volumineuse du dataset (56 % des enregistrements), en juillet 2020 (−0,0133) — panne qui n'agit
d'ailleurs sur le score qu'à travers deux autres règles mineures, `COMP_END_LAT` et `COMP_END_LNG`.

C'est pourquoi le tableau de bord doit présenter l'attribution à côté du score, et pourquoi un suivi
du volume **par source** serait le complément le plus utile (`03`, §10).

## 6. Résultats sur données réelles

### 6.1 Observations communes aux deux lots

- **Unicité = 1,0 exactement.** Aucun doublon dans 7,7 millions de lignes (voir `01_profiling.md`).
- **Conformité ≈ 1,0.** `unreadable_count` vaut 0 partout ; les seuls défauts de format proviennent des
  règles `regex` (150 codes postaux en 2022-06).
- **`VAL_LAT` et `VAL_LNG` : zéro violation**, ce qui confirme les bornes géographiques.

Deux dimensions sur cinq sont donc structurellement proches de 1 sur les données réelles. **Ce n'est pas
un défaut des règles, c'est une propriété du dataset** — et c'est ce qui rend l'injection de fautes
(partie 3) indispensable : sans défauts connus, l'efficacité des règles d'unicité et de conformité ne
peut être mesurée.

### 6.2 Défauts réellement détectés

| Règle | Lot | Erreurs | Nature |
|---|---|---|---|
| `CONF_ZIPCODE` | 2022-06 | 150 | codes postaux mal formés |
| `CONS_DURATION` | 2022-06 | 34 | accidents de plus de 30 jours |
| `CONS_DURATION` | 2017-06 | 19 | idem |
| `VAL_PRESSURE` | 2022-06 | 4 | pression à 0,0 inHg |
| `VAL_PRECIP` | 2022-06 | 1 | précipitations hors bornes |
| `COMP_CITY` | les deux | 2 à 4 | ville absente |

Les sentinelles extrêmes du dataset (−89 °F, 207 °F, 1087 mph, 140 mi) n'apparaissent dans aucun des
deux lots de juin : ce sont des extrêmes **globaux**, répartis sur 87 mois.

### 6.3 Exécution sur le dataset complet

7 728 394 enregistrements évalués en **82,5 s** (pic mémoire 5,1 Go), soit deux jobs Spark pour
49 règles.

| Dimension | Score | Enregistrements concernés | Part du dataset |
|---|---|---|---|
| Complétude | 0,9527 | **4 145 223** | 53,6 % |
| Validité | 1,0000 | 634 | 0,008 % |
| Unicité | 1,0000 | 0 | 0 % |
| Cohérence | 0,9999 | 5 477 | 0,07 % |
| Conformité | 1,0000 | 3 017 | 0,04 % |
| **Score global** | **0,9858** | | |

Les règles de validité font enfin apparaître les sentinelles repérées au profilage :

| Règle | Erreurs | Valeurs visées |
|---|---|---|
| `VAL_PRESSURE` | 448 | pression à 0,0 et 58,63 inHg |
| `VAL_TEMPERATURE` | 63 | −89 °F et 207 °F |
| `VAL_WIND_SPEED` | 21 | 1087 mph |
| `VAL_VISIBILITY` | 15 | 140 mi |
| `VAL_PRECIP` | 1 | 36,47 in |
| **Sous-total sentinelles** | **548** | |
| `VAL_DISTANCE` | 86 | distances > 100 mi (§3.1) |
| **Total dimension Validité** | **634** | |

Les 548 **sentinelles** sont des valeurs physiquement impossibles ; les 86 distances sont
physiquement représentables mais invraisemblables pour un incident ponctuel. La distinction importe :
les premières sont détectées par une limite physique, la seconde par un arbitrage de domaine.

Ces 634 enregistrements sur 7,7 millions étaient invisibles dans les deux lots de juin : un défaut rare
mais réel ne se voit qu'à l'échelle du dataset entier, ce qui justifie de conserver une exécution
globale à côté du traitement par lots.

**Mesure de l'étendue réelle d'un défaut.** La somme des échecs des règles de complétude atteint
11 706 659, alors que **4 145 223 enregistrements seulement** sont concernés. Les défauts se
recouvrent largement : un enregistrement sans coordonnées de fin est souvent aussi sans précipitations
ni refroidissement éolien. Compter les échecs de règles surestime l'étendue d'un facteur 2,8 ; c'est
précisément ce que `records_affected` corrige.

## 7. Limites

1. **Les bornes physiques sont des choix.** `VAL_TEMPERATURE` à [−60 ; 135] laisse passer une valeur
   fausse mais plausible (par exemple 75 °F un jour d'hiver). Les règles détectent l'impossible, pas
   l'improbable. `VAL_DISTANCE` à 100 miles est le cas limite : c'est un jugement de domaine, pas une
   impossibilité physique.
2. **Les poids ne sont pas validés empiriquement.** Il n'existe pas de vérité terrain sur le « vrai »
   coût relatif d'un défaut de complétude face à un défaut de validité.
3. **La cohérence est sous-représentée** : 5 règles seulement, faute de relations entre colonnes
   exploitables dans ce dataset.
4. **Le score reste resserré** dans la partie haute de l'échelle. La correction du catalogue l'a rendu
   discriminant entre lots (0,93 contre 0,99), mais une interprétation absolue de « 0,99 » resterait
   trompeuse. Le tableau de bord (partie 5) affiche donc l'évolution du score, et non sa seule valeur.
5. **La portée d'une règle décide de son indépendance au transport.** 47 des 49 règles portent sur une
   ligne et donnent le même résultat quel que soit le découpage des données ; `UNIQ_ID` et `UNIQ_ROW`
   portent sur un *ensemble* et ne le peuvent pas — un doublon dont les deux copies tombent dans des
   micro-lots différents leur est invisible. Ce n'est pas un défaut d'écriture, c'est une propriété de
   leur portée, mesurée par la vérification streaming (`06`, §6.5). Le catalogue ne déclare pas cette
   propriété ; elle est implicite dans le type de règle.