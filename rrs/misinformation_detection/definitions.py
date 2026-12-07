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
Thème. Tout débat public sur l'argent en France : ce qu'il coûte de vivre, ce qu'il coûte de produire, ce que l'État prélève et dépense, et les choix économiques proposés pour changer cela.

Ce que cela couvre. Le budget des ménages : revenus, salaires, prix (alimentation, courses, transports), énergie (factures d'électricité et de gaz, chauffage, prix des carburants), logement (loyers, charges, prix de l'immobilier, crédit immobilier, accession à la propriété, crise du logement, logement social, mal-logement), santé, retraites, prestations et aides ; les charges, les coûts (dont l'énergie) et les aides des entreprises ; les marges et profits des entreprises lorsqu'ils sont mis en cause dans les prix payés en France ou visés par un choix politique ou économique (taxe sur les superprofits, blocage ou encadrement des prix, contrôle des marges, conditions attachées aux aides publiques) ; les impôts, taxes et droits de douane, et la question de qui doit les payer, y compris la taxation des hauts patrimoines et des plus riches (taxe Zucman, ISF, flat tax, exil fiscal, justice fiscale) ; les finances publiques (dépense, budgets des services publics, dette, déficit, notation, fraude) et les négociations budgétaires (PLF, PLFSS, 49.3, censure) lorsqu'un choix fiscal ou social est en jeu ; l'économie du pays (emploi, croissance, industrie, commerce, Europe et accords commerciaux) ; ainsi que les causes avancées, les responsabilités désignées et les programmes économiques de campagne.

Y figurent les chiffres comme les récits qui les accompagnent, la contestation des chiffres officiels et des institutions, les exemples étrangers invoqués comme argument, les propositions désignées par le nom de leur auteur, et les contre-récits autant que les récits dominants.

Règle de décision. L'extrait est dans le thème seulement s'il contient au moins une phrase qui parle d'argent en France : un prix, un revenu, un salaire, un impôt ou une taxe, une dépense ou une recette publique, une dette, une aide, un coût pour les ménages ou les entreprises. Cite cette phrase. Si aucune phrase ne remplit cette condition, l'extrait est hors thème, même s'il contient un mot économique.

Extraits mixtes. Un extrait peut mêler plusieurs séquences. Ne juge que le propos principal. Ignore les publicités, les jeux et concours, les annonces de programme (« on en parle dans quelques instants »), la météo et les titres d'actualité sans développement. Un mot économique présent seulement dans ces séquences ne suffit pas.

Hors thème :
- le vocabulaire économique au figuré (« à la rigueur », « payer le prix », « taux de participation ») ;
- les élections, la vie politique nationale ou locale, l'identité, la religion, la sécurité ou la délinquance, sauf si un choix fiscal, budgétaire ou social y est discuté ;
- les guerres, conflits et relations internationales, sauf si le propos chiffre ou décrit un effet sur les prix, les revenus ou les finances publiques en France ;
- l'économie d'un autre pays traitée pour elle-même ;
- le fonctionnement d'une institution, d'un organisme ou d'un service public sans enjeu d'argent public ni de coût pour les ménages ou les entreprises ;
- la vie d'une entreprise sans enjeu collectif : nominations, stratégie, résultats financiers ou cours de bourse présentés pour eux-mêmes, sans lien avec les prix payés en France ni avec une mesure publique ;
- l'énergie ou le logement traités sans enjeu de prix, de coût ou de revenu (météo, technique, géopolitique sans effet sur les prix) ;
- car traités ailleurs : le coût de l'immigration pour les finances publiques, et le coût des politiques climatiques et de la transition énergétique pour l'État ou l'économie (subventions aux renouvelables, EPR, ZFE…).

Exception. Quand le propos relie une politique énergétique, migratoire, sécuritaire ou internationale à un prix, une facture, un loyer, un salaire ou un impôt payé en France, il reste dans le thème.

Définition. Est de la désinformation « pouvoir d'achat » une affirmation présentée comme un fait, vérifiable, sur l'argent en France — ce que coûte la vie, ce que les gens gagnent ou reçoivent, ce que l'État prélève et dépense, l'économie du pays et les choix proposés pour la changer — qui est fausse ou trompeuse au regard des données officielles ou des faits établis. C'est l'affirmation factuelle qui est jugée, pas le récit qu'elle sert.

Formes fréquentes :
1. Exagérer ou généraliser une hausse ou un niveau de prix : prix extrême relevé dans une station présenté comme le prix moyen national, hausse en centimes ou en pourcentage gonflée, facture ou loyer « qui a doublé » sans que ce soit le cas.
2. Attribuer faussement une hausse ou une baisse : accuser une cause qui n'a pas joué, ou nier une cause avérée (par exemple présenter la hausse récente du litre comme due surtout aux taxes alors qu'elle vient essentiellement du prix du pétrole ; ou affirmer des « marges abusives » des stations sans élément, ou les nier contre l'évidence).
3. Présenter une baisse annoncée comme acquise. Exemple : une enseigne promet 30 centimes de baisse par litre « dans les deux jours », alors que les prix relevés ne montrent pas cette baisse.
4. Décrire faussement une aide, un droit, une loi, une règle ou une institution : aide qui n'existe pas ou présentée à tort comme supprimée ou générale, mauvais bénéficiaires, montant ou durée ; rapports ou chiffres attribués à tort à la Cour des comptes, à l'INSEE, à la Banque de France ou à un ministre.
5. Donner un chiffre faux ou déplacé : SMIC, RSA, retraite ou salaire moyen, allocation chômage, dette, déficit, charge d'intérêts, coût d'une mesure, recettes d'une taxe, faillites, emplois — mauvais ordre de grandeur, millions et milliards confondus, total attribué à une seule cause.
6. Gonfler la part prélevée par l'État. Exemple : « 60 %, 70 %, voire 85 % du prix du litre sont des taxes ». À un prix proche de 2 € le litre, l'accise et la TVA pèsent environ 45 à 50 % du prix.
7. Présenter l'État comme gagnant mécanique d'une hausse des prix (« plus le prix monte, plus l'État s'enrichit ») : l'accise est fixe par litre, seule la TVA suit le prix, et la baisse des volumes vendus peut faire baisser les recettes totales.
8. Présenter un mécanisme économique contesté comme certain (« une baisse de taxe se finance toute seule »), sans source et à l'encontre des chiffrages publics.
9. Comparer de façon trompeuse avec un autre pays ou une autre époque : mesure étrangère mal décrite ou attribuée à un pays qui ne l'a pas prise, prix avec et sans taxes mélangés, montants nominaux comparés sans tenir compte de l'inflation.
10. Présenter un chiffre ancien comme actuel, ou un cas local comme une moyenne nationale.
11. Nier sans fondement un fait établi ou un chiffre officiel (« aucune étude ne montre… », « les chiffres officiels sont truqués »).

Ce qui n'en est pas :
- les témoignages et expériences personnelles (« mon plein m'a coûté 90 euros »), sauf s'ils sont généralisés en un chiffre national faux ;
- un prix relevé dans une station ou un magasin précis, donné comme tel ;
- les opinions, ressentis, slogans et jugements de responsabilité (« c'est une arnaque », « racket fiscal ») ;
- les propositions, promesses, prévisions et conseils pratiques ;
- les estimations débattues entre experts quand l'ordre de grandeur est juste, et les chiffres approximatifs mais justes ;
- une affirmation fausse corrigée dans le même extrait (fact-check, journaliste, ministre ou expert qui rectifie) ;
- l'humour, la satire, les publicités.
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
- analysis : la phrase demandée par la règle de décision du thème quand il y en a une, puis ton raisonnement, court ;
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
- law_mentioned : l'extrait cite-t-il une loi, un décret, un projet ou une proposition de loi, un \
article de code, ou un règlement ou une directive de l'Union européenne ? "française", "européenne", \
"les deux" ou "aucune". Une mesure, une aide ou une taxe citée sans référence à un texte compte \
comme "aucune" ;
- law_reference : le texte cité, tel qu'il est nommé dans l'extrait (« loi Hulot », « directive \
européenne sur… »), sans ajouter de numéro ni de date qui n'y figurent pas. Chaîne vide si aucun ;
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
