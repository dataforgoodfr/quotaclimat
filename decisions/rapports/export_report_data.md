# Exporter les données d'un rapport vers Google Sheets

Le flow `export_report_data` (Windmill `f/quotaclimat/export_report_data`, Kestra `quotaclimat/export-report-data`, lancé à la main) exécute les requêtes SQL d'un rapport sur la base Baromètre et écrit chaque résultat dans un onglet d'un Google Sheet. Il sert aux graphiques faits hors de Metabase (par exemple un graphique à bulles avec le nom de chaque point). Code : [`quotaclimat/reports/export_report_data.py`](../../quotaclimat/reports/export_report_data.py) ; flow : [`docs/kestra_flows.md`](../../docs/kestra_flows.md#export-report-data).

**Où sont les Sheets** : dans le dossier Drive `Rapports` du dossier partagé des données de référence (celui des Google Sheets importés par dbt, dont l'identifiant est le secret `EXTERNAL_SOURCES_DRIVE_FOLDER`). Le flow trouve ce dossier par son nom, puis chaque Sheet par son nom : aucun identifiant de plus à gérer.

## Conventions de nommage (pas de fichier de configuration)

| Quoi | Nom | Exemple |
|---|---|---|
| Google Sheet | le nom du dossier du rapport | `2027-02-pub-desinformation` |
| Requête exportée | le nom de l'onglet suivi de `_sheet` | `queries/part_temps_de_pub_prox_mesinfo_par_annonceurs_sheet.sql` → onglet `part_temps_de_pub_prox_mesinfo_par_annonceurs` |

- **Seules les requêtes dont le nom se termine par `_sheet.sql` sont exportées**, chacune dans l'onglet qui porte son nom sans ce suffixe. Les autres requêtes de `queries/` (graphiques Metabase, contrôles) ne sont pas exportées. Le suffixe dit donc qu'un onglet de ce nom existe, ou sera créé au premier export.
- Une requête : SQL brut, **une seule requête `SELECT`** (ou `WITH ... SELECT`) par fichier, sans variable Metabase (ses paramètres sont des constantes dans la requête). Le nom de l'onglet (le nom de la requête sans `_sheet.sql`) est fait de lettres, chiffres, `_` et `-`, commence par une lettre ou un chiffre, et fait au plus 100 caractères.
- **Colonnes remplacées** : celles du résultat de la requête, à partir de A (8 colonnes → A à H), sur toutes les lignes. Ce qui est à droite (graphique, notes) ne bouge pas. Si une requête perd une colonne, l'ancienne colonne reste dans le Sheet : la vider à la main.
- **Jamais d'identifiant ni d'adresse de Sheet** dans le dépôt, qui est public : seul l'identifiant du dossier partagé est un secret.
- Renommer une requête `_sheet` change son onglet : l'export suivant crée un nouvel onglet, l'ancien (et son graphique) reste. Renommer l'onglet à la main avant l'export.

## Ce que fait le flow

1. Il cherche le dossier `Rapports`, puis le Sheet nommé comme le rapport dans ce dossier, et refuse un Sheet lisible sans identifiant (« Tous les utilisateurs disposant du lien », publié sur le web).
2. Il exécute les requêtes `_sheet` de `queries/`, chacune dans une transaction en lecture seule, avec un utilisateur Postgres en lecture seule.
3. Il remplace, en une seule requête à Google (tout ou rien), le contenu de l'onglet de chaque requête `_sheet`, en-têtes compris : les valeurs des colonnes du résultat sont effacées puis réécrites depuis la ligne 1. Les formats, les graphiques et les autres onglets ne bougent pas. Un onglet absent est créé.
4. Il écrit dans l'onglet `_export` la date et l'heure de l'export (heure de Paris), le rapport, la version du pipeline et le nombre de lignes de chaque onglet. La date est dans un onglet à part pour ne pas décaler les plages de données des graphiques.

Les nombres restent des nombres dans le Sheet ; un texte n'est jamais lu comme une formule ; une valeur vide (NULL) donne une cellule vide ; les dates sont écrites en texte `AAAA-MM-JJ`.

Les journaux ne contiennent que les noms (rapport, Sheet, onglets, requêtes) et les nombres de lignes, jamais une valeur : les résultats sont des données de suivi non publiées.

## Mettre en place l'export d'un rapport

1. Créer le Google Sheet **à la main** dans le dossier `Rapports` du dossier partagé (le flow n'en crée pas), nommé comme le dossier du rapport (par exemple `2027-02-pub-desinformation`). Partage restreint à l'équipe, sans lien public.
2. Une seule fois : partager le dossier `Rapports` en **éditeur** avec le compte de service d'écriture (adresse `...@....iam.gserviceaccount.com`, la même que pour `Inventaire_des_marques`). Le compte doit voir le dossier pour le trouver, et les Sheets créés dedans héritent du partage. Ne jamais partager tout le dossier partagé avec ce compte.
3. Ajouter les requêtes, nommées `<onglet>_sheet.sql`, dans `queries/` du dossier du rapport, et ajouter le nom du dossier à la liste déroulante `report` des deux copies du flow (`enum` de `infrastructure/windmill/f/quotaclimat/export_report_data__flow/flow.yaml`, `values` de `infrastructure/kestra/flows/main_quotaclimat_exportreportdata.yaml` ; un test échoue si un rapport y manque). Fusionner dans `main` : le flow tourne sur l'image construite depuis `main`, et la liste déroulante de Windmill n'est mise à jour qu'au déploiement du flow (`wmill sync push`, voir [`docs/windmill_flows.md`](../../docs/windmill_flows.md)).
4. Lancer le flow `f/quotaclimat/export_report_data` dans Windmill en choisissant le rapport dans la liste déroulante `report` (par exemple `2027-02-pub-desinformation`). Pour vérifier sans écrire : `apply` à `false` (les requêtes tournent et le Sheet est contrôlé, rien n'est écrit). En cas de succès, le résultat du run dans Windmill donne le lien du Sheet et le nombre de lignes de chaque onglet ; le lien n'ouvre le Sheet qu'aux personnes avec qui il est partagé.
5. Faire le graphique dans l'onglet de la requête, à droite de ses colonnes, ou dans un autre onglet. Ne rien écrire à la main dans les colonnes exportées : tout y est remplacé au prochain export.
6. **Plage du graphique** : le flow ne modifie pas les graphiques (l'API ne permet pas de les réécrire sans perdre les réglages faits à la main). Pour que le graphique suive le nombre de lignes, lui donner une plage ouverte, sans numéro de ligne de fin, par exemple `A1:E` au lieu de `A1:E73`. Les lignes vides sous les données sont effacées à chaque export. À vérifier une fois sur le graphique : il ne doit pas afficher de point vide.

En local : `poetry run python -m quotaclimat.reports.export_report_data --report <dossier> [--check]`, avec les variables `POSTGRES_*`, `EXTERNAL_SOURCES_DRIVE_FOLDER` et `GOOGLE_SHEETS_EDITOR_SERVICE_ACCOUNT_JSON` (et `REPORTS_DRIVE_FOLDER_NAME` si le dossier des Sheets ne s'appelle pas `Rapports`).

## Rafraîchir les données d'un rapport

Les requêtes de `queries/` font foi (voir [`decisions.md`](decisions.md)) : on ne colle pas à la main dans le Sheet un résultat obtenu dans Metabase.

1. Si une requête a changé, la fusionner dans `main` et attendre la construction de l'image (le flow lit les requêtes de l'image).
2. Lancer le flow `f/quotaclimat/export_report_data` (Windmill) en choisissant le rapport dans la liste déroulante `report`.
3. Ouvrir le Sheet par le lien du résultat du run dans Windmill, vérifier l'onglet `_export` (date de l'export, nombre de lignes de chaque onglet), puis le contenu attendu de chaque graphique, décrit dans la carte des graphiques du `decisions.md` du rapport.
4. Dans le Google Doc du rapport, cliquer sur « Mettre à jour » au-dessus de chaque graphique collé depuis le Sheet. Un graphique Sheets collé dans un Doc reste lié mais ne se met pas à jour seul : la version du Doc ne change que quand on le décide.
5. Si la plage de dates analysée bouge encore, noter la date du rafraîchissement dans le sous-titre du graphique.

## Construire un graphique à bulles (une fois)

Metabase n'écrit pas de nom à côté des points d'un nuage de points : un graphique qui doit nommer ses bulles se fait dans Google Sheets (Insertion, Graphique, type « Graphique à bulles »). Il attend les colonnes dans cet ordre, que la requête doit produire :

| Colonne | Rôle dans le graphique |
|---|---|
| 1 (par exemple `etiquette`) | ID, écrit à côté de la bulle ; vide pour un point sans nom (une moyenne) |
| 2 (`x`) | axe horizontal, numérique (Sheets n'accepte pas de catégorie en abscisse d'un graphique à bulles) |
| 3 | axe vertical |
| 4 (`serie`) | série, donc couleur et légende |
| 5 (`taille`) | taille de la bulle ; une racine carrée de la mesure rend la surface proportionnelle à la mesure |

Les colonnes suivantes ne servent qu'à vérifier.

- Plage de données : les cinq premières colonnes de l'onglet, en-têtes en première ligne, en plage ouverte (`A1:E`, voir ci-dessus).
- Les couleurs des séries et les axes se règlent dans l'éditeur de graphique (l'API ne les règle pas pour un graphique à bulles) ; les couleurs retenues sont dans le `decisions.md` du rapport.
- Ne jamais déplacer un point à la main : il reviendrait à l'export suivant. Si des étiquettes se chevauchent, agrandir le graphique.
- Copier le graphique et le coller dans le Google Doc en gardant le lien avec la feuille de calcul.
