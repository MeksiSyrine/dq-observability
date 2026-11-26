10 — Explorateur du pipeline (make frontend)
1. Rôle

Power BI répond à « que disent les données ». L'explorateur répond à « que fait le système, et qu'est-ce que ça produit ». Il montre les dix étapes, de raw à notify, plus le tableau de bord et la branche streaming. Chaque étape affiche ses artefacts réels : tableaux, une courbe (le score global), une barre (le volume par lot), l'email rendu, les captures du tableau de bord.

Il remplace le terminal pendant la soutenance. Il ne remplace pas Power BI : une seule courbe, une seule barre, tout le reste est tableau ou texte. La séparation des deux restitutions est argumentée dans 05, §6 — le jour où elles se recouvrent, l'une des deux est de trop.

Chaque étape expose six champs, toujours les mêmes : rôle, commande, entrées/sorties, résultat, décision prise à cette étape, et renvoi vers la documentation. C'est le cinquième qui distingue l'explorateur d'un schéma d'architecture : il ne montre pas seulement ce que fait une étape, mais pourquoi elle est faite ainsi.

2. Deux modes, et le mode risqué est facultatif
Mode	Quand	Ce qui se passe
Statique	toujours ; c'est celui qu'on présente	frontend/index.html ouvert en file://. Aucun serveur, aucun réseau. Les boutons affichent le dernier résultat enregistré.
Exécution	si make frontend-serve tourne	Quatre commandes rapides deviennent exécutables ; leur sortie est analysée et rendue en tableaux.

Au chargement, la page appelle GET /api/health une seule fois, et seulement si elle est servie en HTTP. Une absence de réponse, une erreur ou une ouverture en file:// laissent la page en mode statique, sans message d'erreur. C'est le même principe que le mode à blanc du notifieur (03, §7.1) : ce qui peut échouer n'est jamais ce dont la démonstration dépend.

3. Une page générée, jamais écrite à la main

scripts/build_frontend.py n'utilise que la bibliothèque standard. Il lit exports/*.csv, results/ et config/*.yml, et produit le HTML, le CSS, le JavaScript et les graphiques, qui sont du SVG généré par Python. Il n'y a ni framework, ni npm, ni bibliothèque de graphiques, ni ressource distante. Le YAML est lu par un petit analyseur limité au sous-ensemble utilisé par le projet, testé sur les vrais rules.yml (49 règles) et schema.yml (46 colonnes).

Pourquoi aucun framework. Le raisonnement est le même que celui qui écarte HDFS en 00, §3.2 : React ou Angular ajouteraient un runtime, une étape de build et un arbre de dépendances pour gérer une seule variable d'état — l'étape sélectionnée. Ils coûteraient surtout les deux propriétés qui font la valeur de cette page : les empreintes de contenu des bundlers cassent le déterminisme (§4), et les chemins absolus des assets cassent l'ouverture en file:// (§2). Le détail est en 00, §3.12.

Les chiffres viennent des fichiers. Une source absente ou illisible affiche « non calculé » dans sa carte : le générateur n'invente rien et ne plante pas (testé sur un répertoire vide et sur des fichiers corrompus). Les compteurs de l'en-tête suivent la même règle :

Compteur	Source
tests	results/tests/junit.xml, écrit par make test
contrôles verify	results/verify/summary.json, écrit par make verify
incidents, alertes	exports/alerts.csv
« en-tête identique au contrat »	results/conversion_stats.json (contract_columns_missing, columns_not_in_contract)

Les adresses email ne sont jamais reprises. L'email affiché vient de body_html (results/notifications/dryrun.jsonl), mais les champs from et to de ce fichier ne sont pas lus. Un test le vérifie.

4. Déterminisme, et le contrôle qu'il permet

index.html ne contient aucun horodatage, aucun chemin absolu et aucun identifiant aléatoire, et son JSON est trié. Deux générations sur les mêmes fichiers produisent les mêmes octets. C'est ce qui rend possible le contrôle ajouté à scripts/verify.py (« frontend page up to date ») : la page est régénérée dans un fichier temporaire et comparée octet à octet à frontend/index.html. Une différence signifie que les exports ont changé depuis la génération de la page, qui est donc périmée.

C'est une garantie que le tableau de bord n'offre pas : le .pbix est construit à la main et peut vieillir sans que rien ne le signale (05, §8.6). Une page périmée est ici un contrôle en échec, pas un mensonge silencieux.

Un piège évité : la page affiche le résultat de verify, et verify contrôle la page. Si le résumé lu par la page contenait le statut du contrôle de fraîcheur, ou de l'état du dépôt git, chaque exécution de verify modifierait la page et l'exécution suivante la déclarerait périmée, indéfiniment. summary.json compte donc ces contrôles dans son total, mais ne les liste pas : « working tree clean », « no data or secrets tracked », « frontend page up to date ». Lors de la première installation seulement, la page générée avant tout make verify est signalée périmée une fois ; make frontend règle la situation définitivement.

Conséquence pratique : make frontend après tout ce qui modifie un export ou un résultat (make pipeline, make detect, make notify, make test, make stream-verify). C'est voulu : la page doit refléter les artefacts, et verify le signale si ce n'est pas le cas.

5. Le serveur d'exécution : étroit par construction

scripts/serve_frontend.py n'utilise que la bibliothèque standard (http.server et subprocess).

Il écoute sur 127.0.0.1 uniquement (port 8080, modifiable par --port).
POST /api/run accepte {"id": "<clé>"}. La clé sélectionne une commande écrite en dur dans le fichier, sous forme de liste d'arguments et non de chaîne passée à un shell : aucune donnée venant du client n'entre dans une commande. Une clé inconnue reçoit une réponse 400.
clé	commande
verify	make verify
notify_dryrun	make notify
notify_email	make notify TRANSPORT=email ARGS=--force (la page demande confirmation)
rules_month	make rules-month YEAR=2020 MONTH=7
Requêtes intersites refusées. L'en-tête Host doit désigner ce serveur, ce qui protège contre le DNS rebinding. Un en-tête Origin, s'il est présent, doit aussi le désigner, et le corps doit être du JSON. Sans ces règles, n'importe quelle page ouverte dans le navigateur du présentateur pourrait déclencher un envoi d'email.
Un seul travail à la fois : une seconde requête reçoit 409 avec le nom du travail en cours. Au-delà de 180 s, le groupe de processus est tué (make et ce qu'il a lancé), et la réponse l'indique.
Les commandes longues ne sont jamais derrière un bouton : convert, pipeline, test ou stream-verify.

La sortie n'est jamais affichée brute par défaut : les fonctions parse_* du générateur la transforment en tableaux. Ce sont les mêmes fonctions qui produisent les résultats enregistrés, donc une exécution réelle et un résultat enregistré s'affichent de la même façon. Le texte brut reste accessible dans un dépliant « sortie brute ».

6. Limites
Un bouton modifie l'état qu'affiche la page. make notify (mode à blanc) réécrit dryrun.jsonl. Tant que le registre sent.csv indique que tous les incidents ont déjà été envoyés par email, ce nouveau mode à blanc ne contient plus d'email : un make frontend ultérieur afficherait alors « non calculé » pour l'email. La page déjà générée n'est pas touchée, et la présentation non plus. make notify ARGS=--force reconstitue l'email simulé sans rien envoyer.
Les durées attendues sont indicatives : make rules-month prend environ 30 s sur la machine de développement, essentiellement le démarrage du conteneur et de Spark.
La page est imprimable (toutes les étapes se déplient à l'impression). Les largeurs de cartes, les écarts et les marges suivent la largeur de la fenêtre : la mise en page a été vérifiée sans débordement sur 1 366 px à 100 %, 125 % et 150 % de zoom navigateur. En dessous d'environ 900 px utiles, le flux défile horizontalement.
La page est un instantané, pas un moniteur. Elle montre l'état des artefacts au moment de la génération ; seules les quatre commandes de la liste blanche produisent un résultat frais, et uniquement en mode exécution.