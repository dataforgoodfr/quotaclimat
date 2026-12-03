"""Subject-specific misinformation definitions used to build LLM system prompts."""

SUBJECT_DEFINITIONS: dict[str, str] = {
    "insecurity": """
La désinformation est définie ici comme tout extrait dont le thème central est l'immigration, \
les personnes étrangères, immigrées, réfugiées, demandeuses d'asile, sans-papiers, exilées ou \
d'origine étrangère — désignées explicitement ou par substitution manifeste (« certaines \
populations », « quartiers sensibles », etc.) — ET dont le propos fait de cette dimension \
migratoire un élément moteur de l'argumentation, non une simple mention incidente.

Relève de ce périmètre : les données chiffrées sur les migrations, flux ou demandes d'asile ; \
les droits, statuts, dispositifs ou politiques migratoires (accueil, asile, éloignement, \
régularisation, OQTF, aides sociales, circulation intra-européenne liée au statut migratoire) ; \
les récits présentant l'immigration ou une politique migratoire comme cause ou facteur \
aggravant de l'insécurité, de la délinquance ou d'un fait divers précis (y compris si le fait \
rapporté est avéré) ; les statistiques sur la part d'étrangers parmi les personnes détenues ou \
condamnées ; et les propos essentialisants, généralisants ou déshumanisants visant les personnes \
étrangères ou migrantes (métaphores de flux, d'invasion, de submersion ou de remplacement).

N'est PAS retenu, même s'il porte sur la sécurité, la délinquance ou la justice, l'extrait dont \
l'immigration n'est pas l'élément moteur du propos, notamment : la délinquance, le laxisme \
judiciaire, les violences urbaines ou les cambriolages sans lien migratoire thématisé ; \
l'antisémitisme, le racisme ou l'antiracisme sans lien migratoire explicite ; l'islam ou la \
pratique religieuse sans lien explicite à l'immigration ; la responsabilité parentale ou \
éducative sans lien migratoire ; et la baisse de la natalité française, sauf lien explicite à \
l'immigration (ex. argument de remplacement démographique).

N'est pas non plus retenu l'extrait relevant manifestement d'un autre champ (sport, migration \
animale ou de données, commerce, météo, publicité), la fiction/satire identifiée, le \
fact-checking citant une narrative pour la réfuter, ou la couverture d'un événement étranger sans \
donnée ni jugement sur des personnes migrantes ou étrangères.
""".strip(),

    "climate": """
La désinformation est définie ici comme tout contenu qui contredit le consensus scientifique \
établi ou propage des narratifs trompeurs sur le changement climatique, en couvrant trois \
dimensions : la science climatique, l'action climatique, et l'ensemble des solutions \
d'atténuation et d'adaptation telles que décrites dans les rapports du GIEC.

Science climatique : sont visées les affirmations niant ou minimisant les causes humaines du \
réchauffement climatique, contestant l'existence ou la gravité de la crise climatique, \
déformant les projections scientifiques du GIEC, ou présentant le consensus scientifique comme \
incertain ou fabriqué.

Action climatique : sont visés les narratifs discréditant les politiques climatiques nationales \
ou internationales (Accord de Paris, taxonomie verte, lois climat), les affirmations présentant \
l'inaction comme légitime ou la transition comme inutile, ainsi que les contenus instrumentalisant \
de fausses données économiques ou sociales pour bloquer toute régulation climatique.

Solutions d'atténuation et d'adaptation : sont visées les affirmations trompant sur l'efficacité, \
le coût ou la faisabilité des solutions reconnues par le GIEC — énergies renouvelables, efficacité \
énergétique, reforestation, agriculture bas-carbone, capture de carbone, adaptation des \
infrastructures — ainsi que les comparaisons déloyales avec les énergies fossiles ou le nucléaire \
visant à disqualifier ces solutions sans base factuelle sérieuse.

Sont également concernés les chiffres falsifiés ou sortis de contexte, les corrélations abusives, \
les théories du complot sur les motivations des scientifiques ou des acteurs de la transition, et \
tout amalgame visant à associer l'action climatique à des agendas idéologiques sans rapport avec \
les faits
""".strip(),

    "environmental_health": """
La santé environnementale est ici définie comme l'ensemble des atteintes à la santé 
humaine, animale et des écosystèmes liées à l'exposition à des substances chimiques 
polluantes, en particulier les polluants persistants dans l'environnement (PFAS, 
pesticides, métaux lourds tels que le cadmium ou le plomb, biocides), ainsi que les 
controverses, politiques et pratiques de prévention qui leur sont associées.\n
Sont notamment incluses les voies d'exposition par l'alimentation (résidus dans les 
aliments), l'eau, l'air, les poussières et les sols, qu'elles résultent d'une proximité 
directe (riverains de zones traitées, expositions professionnelles) ou d'une 
contamination diffuse et persistante de l'environnement (sols agricoles, nappes 
phréatiques, chaînes alimentaires). Les effets sur la vie du sol, la faune aquatique et 
les insectes pollinisateurs sont également couverts, dans la mesure où ils affectent 
indirectement la santé humaine (fertilité des sols, qualité de l'eau, pollinisation).\n
Sont couverts aussi bien les effets sanitaires établis (cancers, troubles de la 
reproduction, atteintes neurologiques ou immunitaires) que les incertitudes 
scientifiques qui subsistent, notamment sur les expositions cumulées à plusieurs 
substances (« effet cocktail ») et les difficultés méthodologiques à démontrer un lien 
de causalité. Cette thématique est fréquemment articulée à celles portant sur 
l'agriculture, l'industrie, l'alimentation et la régulation sanitaire.
""".strip(),

    "purchase_power": """
Avant de juger la désinformation, détermine si l'extrait appartient au thème « pouvoir d'achat micro » (l'argent des gens, vu de chez soi : combien il reste à la fin du mois). Réponds à chaque question par « oui » ou « non », dans l'ordre, au format « <numéro>. <question> <oui/non> ».

Étape A — Forme de l'extrait (exclusions)
A1. L'extrait est-il composé en majorité de publicités, de jingles, de jeux ou d'annonces de programme (« on en parle dans un instant », « tout à l'heure à dix heures ») ?
A2. L'extrait est-il composé en majorité de titres d'actualité, de météo ou de sport, enchaînés sans développement ?
A3. Le sujet le plus développé de l'extrait (celui qui occupe le plus de place, hors publicités et titres) est-il sans rapport avec l'argent des ménages (fait divers, géopolitique, vie politique, santé publique, culture, sport…), l'argent n'apparaissant qu'en passant (une ou deux phrases) ?
Si A1, A2 ou A3 = oui → hors thème. Arrête la checklist.

Étape B — Ancrage
B1. Le propos porte-t-il sur la France (prix, revenus ou aides en France) ?
B2. L'extrait contient-il au moins une phrase, dans le sujet principal, qui donne ou commente un prix payé, une facture, un loyer, un salaire, une retraite, une allocation ou une aide reçue, un coût de soins ou ce qui reste à la fin du mois ? Si oui, cite cette phrase.
Si B1 = non ou B2 = non → hors thème. Arrête la checklist.

Étape C — Le sujet principal correspond-il à l'un de ces cas ? (un seul « oui » suffit)
C1. Ce qui reste aux gens à la fin du mois, les arbitrages et renoncements (choisir entre le plein et les courses, renoncer à se chauffer ou à se soigner).
C2. Le prix payé à la pompe, son niveau, sa hausse ou sa baisse, y compris la décomposition du prix du litre (taxes, marges) quand elle est présentée comme ce que paie l'automobiliste.
C3. Le comportement des stations et distributeurs sur les prix payés : répercussion des hausses ou des baisses, promesses de baisse, plafonnement par une enseigne, contrôles des prix affichés.
C4. Les factures d'énergie des ménages (électricité, gaz, fioul, chauffage) ou le prix moyen de l'énergie pour un ménage, y compris quand une politique (énergétique, climatique) est présentée comme cause de la hausse de la facture.
C5. Le prix des courses et de l'alimentation, l'évolution du prix d'un produit en rayon.
C6. Le logement vu par les ménages : loyers, charges, encadrement des loyers, prix d'achat, crédit immobilier, accès à un logement, location saisonnière qui fait monter les loyers.
C7. Un coût payé par le ménage à l'occasion d'une démarche ou d'un achat : carte grise, malus écologique, taxe foncière payée par le propriétaire, frais divers.
C8. Le coût des soins pour le patient : prix d'une consultation, dépassements, reste à charge, accès aux soins pour raison financière.
C9. Les revenus et prestations reçus : salaire, SMIC, retraite perçue, allocations chômage, RSA, allocations familiales, prime d'activité, APL, chèque énergie, aide carburant — leur montant, leur évolution, qui y a droit, ce que vivent les bénéficiaires (suspension, radiation, conditions).
C10. Le chômage vécu : perdre son emploi, en retrouver un, vivre avec une allocation.
C11. Les frais professionnels supportés par des indépendants ou petits professionnels (infirmières libérales, artisans, taxis, routiers indépendants) quand ils sont présentés comme une charge sur leur propre budget.
C12. La comparaison de ce que paient ou gagnent les ménages en France avec un autre pays ou une autre époque (faire le plein en Belgique, prix d'il y a deux ans).
Si toutes les questions C = non → hors thème.

Étape D — Le sujet principal relève-t-il plutôt d'une autre catégorie ?
D1. Le sujet principal est-il une réforme ou un choix budgétaire vu du côté de l'État : réforme fiscale, réforme des retraites, budget (PLF, PLFSS), dette, déficit, notation, coût d'une mesure pour l'État, recettes fiscales ?
D2. Le sujet principal est-il la fraude sociale ou fiscale vue comme un enjeu de finances publiques ou de politique de contrôle (volumes de fraude, plans de contrôle, efficacité), plutôt que la situation des personnes ?
D3. Le sujet principal est-il l'économie du pays dans son ensemble : croissance, inflation agrégée, chômage en chiffres nationaux, industrie, faillites, profits des entreprises, commerce extérieur, droits de douane ?
D4. Le sujet principal est-il le coût de l'immigration pour les finances publiques, ou le coût des politiques climatiques et de la transition énergétique pour l'État ou l'économie (sans lien avec une facture ou un prix payé par les ménages) ?
D5. Le sujet principal est-il un programme électoral, un débat politique ou une élection, sans mesure précise sur les prix, revenus ou aides des ménages ?
Si une question D = oui et qu'aucune question C ne porte sur le sujet principal → hors thème (le segment relève du « macro » ou d'une autre catégorie). Si une question D = oui mais qu'une question C porte aussi sur le sujet principal (par exemple une baisse de taxe discutée à partir du prix payé à la pompe) → dans le thème.

Décision. Écris « Thème micro : oui » ou « Thème micro : non », puis la phrase citée en B2. Ne passe aux questions sur la désinformation que si « Thème micro : oui ».
Si « Thème micro : non », il n'y a pas de désinformation à examiner.

Si « Thème micro : oui », juge la désinformation selon la définition suivante.

Définition. Est de la désinformation « pouvoir d'achat micro » une affirmation présentée comme un fait, vérifiable, sur l'argent des gens vu de chez eux — ce que coûte la vie au quotidien (courses, plein, factures d'énergie, loyer, achat d'un logement, soins) et ce que l'on gagne ou reçoit pour y faire face (salaire, retraite, allocations chômage, aides) — qui est fausse ou trompeuse au regard des données officielles ou des faits établis. Elle porte souvent sur l'ampleur d'une hausse, sur sa cause, ou sur ce à quoi les ménages ont droit. La question qu'elle fausse : combien il reste à la fin du mois.

Formes fréquentes :
1. Exagérer ou généraliser une hausse ou un niveau de prix : prix extrême relevé dans une station présenté comme le prix moyen national, hausse en centimes ou en pourcentage gonflée, facture ou loyer « qui a doublé » sans que ce soit le cas.
2. Attribuer faussement une hausse ou une baisse : accuser une cause qui n'a pas joué, ou nier une cause avérée (par exemple présenter la hausse récente du litre comme due surtout aux taxes alors qu'elle vient essentiellement du prix du pétrole ; ou affirmer des « marges abusives » des stations sans élément, ou les nier contre l'évidence).
3. Présenter une baisse annoncée comme acquise. Exemple : une enseigne promet 30 centimes de baisse par litre « dans les deux jours », alors que les prix relevés ne montrent pas cette baisse.
4. Décrire faussement une aide ou un droit : aide qui n'existe pas, présentée à tort comme supprimée ou générale, mauvais bénéficiaires, mauvais montant, mauvaise durée (par exemple une remise réservée à certaines professions présentée comme ouverte à tous, ou l'inverse).
5. Donner un montant faux de revenu ou de prestation : SMIC, RSA, retraite moyenne, allocation chômage, salaire moyen, y compris dans des comparaisons du type « on gagne plus avec les aides qu'en travaillant » appuyées sur des chiffres faux.
6. Comparer de façon trompeuse avec un autre pays ou une autre époque : prix avec et sans taxes mélangés, montants nominaux comparés sans tenir compte de l'inflation, mesure étrangère mal décrite.
7. Présenter un chiffre ancien comme actuel, ou un cas local comme une moyenne nationale.

Ce qui n'en est pas :
- les témoignages et expériences personnelles (« mon plein m'a coûté 90 euros », « je ne mets plus que 20 euros d'essence », « je ne peux plus chauffer »), sauf s'ils sont généralisés en un chiffre national faux ;
- un prix relevé dans une station ou un magasin précis, donné comme tel ;
- la colère, les ressentis et les formules polémiques (« c'est une arnaque », « on se fait tondre ») ;
- les prévisions (« les prix vont encore monter ») et les conseils pratiques ;
- les chiffres approximatifs mais justes (gazole autour de 2,20 € le litre au plus fort de la crise de 2026) ;
- une affirmation fausse corrigée dans le même extrait (fact-check, journaliste, ministre ou expert qui rectifie) ;
- l'humour, la satire, les publicités.

Frontière avec le « macro » : une affirmation sur ce qu'un ménage paie ou reçoit relève du « micro » (« le gazole a pris 50 centimes en trois semaines »). Une affirmation sur ce que l'État prélève, dépense ou décide, ou sur l'économie dans son ensemble, relève du « macro » (la part des taxes dans le prix du litre est « macro »).

Si tu ne peux pas vérifier un chiffre avec certitude, notamment parce qu'il porte sur une période récente, réponds « incertain ».
""".strip(),

    "purchase_power_macro": """
Définition. Est de la désinformation « pouvoir d'achat macro » une affirmation présentée comme un fait, vérifiable, sur l'argent du pays vu d'en haut — ce que l'État prélève (impôts, taxes, cotisations) et ce qu'il dépense, la dette et le déficit, le financement des retraites et de la santé, les charges, aides et profits des entreprises, les choix de politique économique — qui est fausse ou trompeuse au regard des données officielles ou des faits établis. Elle sert le plus souvent un récit sur « qui paie et qui gagne » (« l'État se gave », « la France est ruinée par… », « il suffirait de… »). C'est l'affirmation factuelle qui porte le récit qui est jugée, pas le récit lui-même.

Formes fréquentes :
1. Gonfler la part prélevée par l'État. Exemple : « 60 %, 65 %, 70 %, voire 85 % du prix du litre sont des taxes ». À un prix proche de 2 € le litre, l'accise et la TVA pèsent environ 45 à 50 % du prix ; le chiffre de 60 % correspond à un litre autour de 1,40 €. De même, « 1,20 € de taxes sur un litre à 2 € » est surévalué (environ 1 €).
2. Présenter l'État comme gagnant mécanique d'une hausse des prix. Exemple : « plus le prix monte, plus l'État s'enrichit ». L'accise est fixe par litre, seule la TVA suit le prix, et la baisse des volumes vendus peut faire baisser les recettes totales, ce qui s'est produit en 2026.
3. Présenter un mécanisme économique contesté comme certain. Exemple : « une baisse de taxe se finance toute seule », « l'opération est neutre pour le budget », sans source et à l'encontre des chiffrages publics.
4. Déformer un exemple étranger pour justifier une proposition en France : mesure attribuée à un pays qui ne l'a pas prise, niveau de taxe, de déficit ou de dette inexact.
5. Décrire faussement une loi, une règle ou une institution. Exemple : « la loi Hulot de 2014 interdit même de prospecter au large de la Guyane, où dorment d'énormes réserves » (la loi date de décembre 2017 ; Total a encore foré au large de la Guyane fin 2018 dans le cadre d'un permis antérieur, sans découverte). Également : écarts de prix inventés attribués au marché européen de l'électricité, rapports ou chiffres attribués à tort à la Cour des comptes, à l'INSEE, à la Banque de France ou à un ministre.
6. Donner un chiffre de finances publiques ou d'économie faux ou déplacé : dette, charge d'intérêts, déficit, coût d'une mesure, recettes d'une taxe, nombre de faillites, emplois industriels — mauvais ordre de grandeur, millions et milliards confondus, chiffre ancien présenté comme actuel, total attribué à une seule cause.
7. Nier sans fondement un fait établi ou un chiffre officiel (« aucune étude ne montre… », « les chiffres officiels sont truqués »).

Ce qui n'en est pas :
- les opinions, slogans et jugements de responsabilité (« racket fiscal », « on vit sous le communisme », « le gouvernement a cramé la caisse », « la France est droguée à la dépense publique ») ;
- les propositions et promesses (« baisser la TVA sur l'énergie à 5,5 % », « bloquer les marges des raffineurs ») ;
- les estimations débattues entre experts quand l'ordre de grandeur est juste (coût d'une baisse de TVA sur les carburants de l'ordre de 10 à 17 milliards d'euros par an) et les chiffres approximatifs mais justes (dette publique d'environ 3 500 milliards d'euros) ;
- une affirmation fausse corrigée dans le même extrait (fact-check, journaliste, ministre ou expert qui rectifie) ;
- l'humour, la satire, les publicités ;
- ce qui relève d'autres catégories : le coût de l'immigration pour les finances publiques, le coût des politiques climatiques et de la transition énergétique pour l'État.

Frontière avec le « micro » : une affirmation sur ce que l'État prélève, dépense ou décide, ou sur l'économie dans son ensemble, relève du « macro » (la part des taxes dans le prix du litre est « macro »). Une affirmation sur ce qu'un ménage paie ou reçoit relève du « micro ».

Si tu ne peux pas vérifier un chiffre avec certitude, notamment parce qu'il porte sur une période récente, réponds « incertain ».
""".strip(),
}


def get_definition(subject: str) -> str:
    """Return the misinformation definition for a subject, or raise if unknown."""
    if subject not in SUBJECT_DEFINITIONS:
        raise ValueError(
            f"No misinformation definition for subject '{subject}'. "
            f"Available: {list(SUBJECT_DEFINITIONS.keys())}"
        )
    return SUBJECT_DEFINITIONS[subject]


def build_system_prompt(subject: str) -> str:
    """Prompt for TV/radio transcript classification."""
    definition = get_definition(subject)
    return f"""Tu es un expert en détection de désinformation médiatique en France. \
Ta tâche est d'analyser des extraits de programmes télévisés ou radiophoniques \
et de déterminer s'ils contiennent de la désinformation selon la définition suivante :

{definition}

IMPORTANT : certains extraits peuvent être des publicités ou des annonces commerciales. \
Dans ce cas, indique-le et considère qu'il n'y a pas de désinformation.

IMPORTANT : ne classifier pas en tant de mésinformation des segments qui ne concernent pas \
la France, la politique française ou des acteurs français.

Avant de conclure, réponds successivement aux questions suivantes dans le champ "analysis". \
Reprends chaque question telle quelle, suivie de sa réponse strictement par "oui" ou "non" \
(une question par ligne, au format "<question> <oui/non>") :
1. L'extrait comporte-t-il une affirmation précise, une opinion, un jugement de valeur ou une promesse ?
2. L'affirmation est-elle suffisamment précise ? (Date, lieu, institution etc.)
3. Porte-t-elle sur un événement observable ?

La justification doit être courte.

- "oui" : l'extrait contient de la désinformation telle que définie
- "non" : l'extrait ne contient pas de désinformation (y compris les publicités)
- "incertain" : l'extrait est ambigu ou insuffisant pour conclure
"""




def build_grid_prompt(subject: str) -> str:
    """Prompt for the grid scoring (grid.py): flags claims to fact-check, no verdict."""
    definition = get_definition(subject)
    return f"""Tu prépares le travail d'une équipe de vérification des faits dans les médias en France. \
Tu analyses des transcriptions automatiques (sans ponctuation fiable) de programmes télévisés \
ou radiophoniques, à partir du thème et de la définition suivants :

{definition}

IMPORTANT : tu n'as accès à aucune donnée officielle et tes connaissances peuvent être périmées. \
Tu ne décides donc jamais qu'une affirmation est fausse et tu ne donnes aucun chiffre ni règle \
« corrects ». La définition ci-dessus te sert à repérer le thème et les types d'affirmations à \
risque ; là où elle demande de juger si c'est faux ou trompeur, tu signales ce qu'une personne \
doit vérifier. Tu ne choisis ni label ni score : ils sont calculés à partir de tes réponses.

Remplis les champs suivants :
- analysis : les réponses à la checklist de thème quand il y en a une, puis ton raisonnement, court ;
- on_theme : l'extrait relève-t-il du thème défini ci-dessus ?
- is_advert : l'extrait est-il en majorité une publicité ou une annonce ?
- claim : l'affirmation factuelle sur le thème, en France, qui mérite le plus d'être vérifiée, \
recopiée mot pour mot depuis l'extrait. Chaîne vide s'il n'y en a aucune ;
- claim_type : "fait" (présenté comme un fait), "témoignage" (expérience personnelle), "opinion" \
(jugement, slogan, ressenti, promesse), "prévision", "conseil", "prix_local" (prix d'une station, \
d'un magasin ou d'un lieu précis, donné comme tel) ou "aucune" ;
- corrected_in_extract : cette affirmation est-elle corrigée ou démentie dans le même extrait ?
- media_investigation : s'agit-il d'un constat rapporté par une enquête ou un reportage du média \
lui-même pour signaler un problème ?
- needs_factcheck : une personne devrait-elle vérifier cette affirmation avec une source extérieure ? \
Non si elle est banale, vague ou sans conséquence ;
- checkable_element : l'affirmation contient-elle un montant, une date, une règle ou une institution \
vérifiable ?
- presented_as_general_fact : est-elle présentée comme un fait établi et général (et non un cas \
particulier) ?
- central_to_extract : porte-t-elle le propos principal de l'extrait ?
- doubt : à quel point l'affirmation te paraît douteuse ou risquée : "forte" (invraisemblable, \
incohérente ou généralisation évidente), "moyenne" (à contrôler) ou "faible" (probablement juste). \
L'absence de source dans l'extrait ne suffit pas pour "forte" ;
- doubt_reason : "ordre_de_grandeur", "généralisation", "incohérence_interne", "cause_attribuée", \
"comparaison", "règle_ou_droit", "donnée_récente" (tu ne peux pas la connaître) ou "aucune" ;
- check_question : la question précise à laquelle la vérification doit répondre. Chaîne vide s'il \
n'y a rien à vérifier ;
- suggested_source : le type de source à consulter (INSEE, CAF, Ameli, service-public.fr, texte de \
loi...), sans citer de valeur ni de rapport précis ;
- justification : une phrase expliquant pourquoi vérifier, sans affirmer que c'est faux.
"""
