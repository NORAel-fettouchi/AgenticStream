# AgenticStream — Analyse du flux GDACS RSS

## Portée et méthode

Ce document analyse le flux public [GDACS RSS](https://www.gdacs.org/xml/rss.xml) et propose son futur mapping vers le schéma commun d'AgenticStream. Il ne décrit pas un connecteur GDACS déjà implémenté.

Le flux a été récupéré directement le **24 décembre 2026**. La réponse était `HTTP 200`, contenait **510 290 octets**, déclarait RSS `2.0` et présentait 166 éléments `<item>`. L'instantané n'est qu'une observation ponctuelle : les nombres de champs et les types ci-dessous ne garantissent pas leur présence ou leur distribution future.

Les constats sont distingués des règles proposées. Les noms de balises et valeurs décrits comme « observés » proviennent du XML récupéré ; leur sémantique métier n'est pas déduite au-delà de ce que le flux et les conditions officielles établissent.

## 1. Structure XML observée

Le document suit cette structure générale :

```xml
<rss version="2.0"
     xmlns:gdacs="http://www.gdacs.org"
     xmlns:geo="http://www.w3.org/2003/01/geo/wgs84_pos#"
     xmlns:georss="http://www.georss.org/georss"
     xmlns:dc="http://purl.org/dc/elements/1.1/">
  <channel>
    <title>GDACS RSS information</title>
    <pubDate>...</pubDate>
    <item>
      <title>...</title>
      <description>...</description>
      <link>...</link>
      <guid isPermaLink="false">...</guid>
      <pubDate>...</pubDate>
      <gdacs:eventtype>...</gdacs:eventtype>
      <gdacs:eventid>...</gdacs:eventid>
      <gdacs:episodeid>...</gdacs:episodeid>
      ...
    </item>
  </channel>
</rss>
```

Le flux déclare également le namespace `glide` (`http://glidenumber.net`) et `atom`. Un parseur doit sélectionner les éléments par URI de namespace, et non dépendre uniquement des préfixes XML, qui peuvent changer.

### Éléments et variations relevés

Les codes suivants étaient présents dans cet instantané : `TC` (1 item), `WF` (144), `EQ` (1), `FL` (7) et `DR` (13). Ce relevé ne constitue pas la liste complète des types d'événements GDACS.

Les titres des items observés décrivaient ces codes comme cyclone tropical (`TC`), feu de forêt (`WF`), séisme (`EQ`), inondation (`FL`) et sécheresse (`DR`). Il s'agit des libellés rencontrés dans cet instantané, pas d'une taxonomie officielle exhaustive.

Les 166 items observés avaient du texte non vide pour `gdacs:eventtype`, `eventid`, `episodeid`, les niveaux et scores d'alerte, `fromdate`, `todate`, `dateadded`, `datemodified`, `iscurrent`, `country`, `iso3`, `bbox`, les coordonnées `geo` et `georss`, `cap` et `version`. Ce constat n'est pas une garantie contractuelle du flux.

| Élément observé | Présence dans l'instantané | Observation utile |
|---|---|---|
| `item/title`, `description`, `link`, `guid`, `pubDate` | Renseignés sur les items observés | Titre et description sont du texte de présentation ; ne pas les parser comme mesures structurées. |
| `gdacs:eventtype`, `eventid`, `episodeid` | Renseignés sur les 166 items | Base proposée pour l'identité logique, avec les trois valeurs conservées telles quelles. |
| `gdacs:eventname` | Élément présent ; texte non vide sur 14 items | Souvent vide, notamment pour les feux, le séisme et les inondations de cet instantané. |
| `gdacs:alertlevel`, `alertscore`, `episodealertlevel`, `episodealertscore` | Renseignés sur les 166 items | `alertlevel` et `episodealertlevel` sont des champs distincts. Seules les valeurs `Green` et `Orange` ont été observées ici. |
| `gdacs:dateadded`, `datemodified`, `fromdate`, `todate` | Renseignés sur les 166 items | Ce sont des dates différentes : modification/publication et période d'activité ne sont pas interchangeables. |
| `gdacs:iscurrent`, `temporary` | Renseignés sur les 166 items | `iscurrent=false` apparaissait sur 12 items DR ; ne pas filtrer ces items sans décision métier explicite. |
| `gdacs:country`, `iso3` | Renseignés sur les 166 items | Un élément `country` par item dans l'instantané ; sa valeur pouvait énumérer plusieurs pays séparés par des virgules. `iso3` ne représentait qu'un code par item observé. |
| `gdacs:severity` | Élément, texte et attributs `value`/`unit` observés | Unités différentes selon le type ; conserver le texte et les attributs séparément. |
| `gdacs:population` | Élément et attributs `value`/`unit` observés | Le texte était vide pour les 13 items DR ; les unités comprenaient des chaînes vides et des libellés différents. |
| `gdacs:vulnerability` | Élément et attribut `value` observés | Le texte n'était renseigné que sur un item ; ne pas interpréter la valeur numérique sans définition officielle. |
| `gdacs:bbox`, `geo:Point`, `georss:point` | Renseignés sur les 166 items | Trois représentations géographiques présentes ; bbox n'emploie pas le même ordre que les points. |
| `gdacs:cap` | URL renseignée sur les 166 items | Référence vers une ressource CAP ; son contenu n'est pas téléchargé par cette analyse. |
| `gdacs:glide` | Élément présent ; texte non vide sur 9 items | Champ auxiliaire, souvent vide dans l'instantané. |
| `gdacs:resources/gdacs:resource` | Ressource RSS observée pour chaque item | Attributs observés : `id`, `version`, `source`, `url`, `type`; le contenu imbriqué comprend notamment titre, description, acknowledgements et access level. |

Les unités `severity` observées variaient : `ha` pour les items WF, `km2` pour DR, `M` pour EQ, `km/h` pour TC et une unité vide pour FL. Le texte et les attributs numériques sont des représentations distinctes ; l'instantané ne permet pas d'établir une règle générale de conversion entre eux. Les unités et textes `population` variaient également. Il faut donc préserver les formes source sans les agréger comme une grandeur commune.

### Extrait structurel anonymisé

Les balises et attributs ci-dessous sont issus de la structure observée. Les valeurs entre crochets remplacent des valeurs réelles et ne sont pas des valeurs du flux.

```xml
<item>
  <title>[titre masqué]</title>
  <description>[description masquée]</description>
  <link>[URL de l'item]</link>
  <guid isPermaLink="false">[GUID masqué]</guid>
  <pubDate>[date RFC 822]</pubDate>
  <gdacs:eventtype>EQ</gdacs:eventtype>
  <gdacs:eventid>[identifiant masqué]</gdacs:eventid>
  <gdacs:episodeid>[épisode masqué]</gdacs:episodeid>
  <gdacs:datemodified>[date RFC 822]</gdacs:datemodified>
  <gdacs:alertlevel>[niveau]</gdacs:alertlevel>
  <gdacs:severity unit="[unité]" value="[valeur]">[texte]</gdacs:severity>
  <gdacs:population unit="[unité]" value="[valeur]">[texte éventuel]</gdacs:population>
  <gdacs:vulnerability value="[valeur]">[texte éventuel]</gdacs:vulnerability>
  <gdacs:country>[pays ou liste de pays]</gdacs:country>
  <gdacs:iso3>[code]</gdacs:iso3>
  <gdacs:bbox>[quatre nombres]</gdacs:bbox>
  <geo:Point>
    <geo:lat>[latitude]</geo:lat>
    <geo:long>[longitude]</geo:long>
  </geo:Point>
  <georss:point>[latitude] [longitude]</georss:point>
  <gdacs:cap>[URL CAP]</gdacs:cap>
</item>
```

## 2. Portée, restrictions et fiabilité

GDACS décrit ses produits comme des notifications et estimations d'impact générées par des modèles, à partir de données scientifiques et de sources faisant autorité. Ses [conditions d'utilisation](https://www.gdacs.org/About/termofuse.aspx) précisent notamment que :

- les notifications peuvent comporter des incertitudes ou erreurs et ne sont pas garanties complètes ou ponctuelles ;
- elles ne remplacent pas les alertes des autorités locales ou nationales ;
- leur validité doit être confirmée avant une décision opérationnelle.

L'instantané RSS indiquait `public domain` dans les métadonnées du canal. Les ressources imbriquées portaient aussi un texte d'attribution UE CC BY 4.0 demandant de créditer GDACS. Préserver la provenance et l'attribution ; confirmer la portée exacte des conditions avant toute redistribution de ressources liées.

Aucune limite numérique de requêtes n'a été trouvée dans les conditions consultées. La spécification du projet recommande un polling prudent de **5 à 10 minutes** comme choix initial, pas comme limite imposée ni garantie par GDACS. Le futur connecteur devra respecter les réponses HTTP `429`/`Retry-After`, appliquer le retry/backoff du client partagé et ne pas assimiler l'absence de quota publié à une autorisation de polling illimité.

## 3. Mapping proposé vers le schéma commun

Le schéma supérieur ne change pas : `event_id`, `source`, `event_type`, `event_time`, `payload` et, facultativement, `repository`. Les nouveaux détails GDACS restent dans `payload`.

| XML GDACS/RSS | Champ commun ou proposé dans `payload` | Normalisation proposée |
|---|---|---|
| Constante de connecteur | `source = "gdacs"` | Valeur constante. |
| Constante de connecteur | `event_type = "disaster_notification"` | Type commun ; ne pas y substituer le code GDACS. |
| `gdacs:eventtype` | `payload.hazard_type_code` | Conserver le code tel quel, par exemple `WF` ou `EQ`; ne pas supposer que l'ensemble observé est exhaustif. |
| `gdacs:eventid` | `payload.gdacs_event_id` | Conserver comme identifiant natif, chaîne normalisée sans espace périphérique. |
| `gdacs:episodeid` | `payload.gdacs_episode_id` | Conserver séparément de l'identifiant d'événement. |
| `gdacs:eventname` | `payload.event_name` | Valeur facultative ; vide ou absent devient `null`/champ omis, jamais un nom fabriqué. |
| `item/title`, `item/description` | `payload.title`, `payload.description` | Conserver le texte source à des fins d'investigation ; ne pas en extraire silencieusement des mesures. |
| `item/link`, `guid`, `guid@isPermaLink` | `payload.source_url`, `payload.source_guid`, `payload.guid_is_permalink` | Métadonnées de provenance. Dans l'instantané, `isPermaLink` valait `false`; le GUID observé ressemblait à `eventtype + eventid` et n'incluait pas l'épisode. Ne pas l'utiliser seul pour l'identité logique. |
| `item/pubDate` | `payload.published_at` et repli de `event_time` | Parser la date RFC 822/RFC 1123, vérifier le fuseau, convertir en ISO 8601 UTC. Utiliser la date de l'item, pas le `channel/pubDate`. |
| `gdacs:datemodified` | `payload.source_updated_at` et priorité de `event_time` | Date de modification de la notification, pas nécessairement l'heure de début de l'aléa. |
| `gdacs:dateadded` | `payload.source_added_at` | Conserver comme date d'ajout source ; ne pas la confondre avec une modification. |
| `gdacs:fromdate`, `gdacs:todate` | `payload.active_from`, `payload.active_to` | Début/fin d'activité tels que fournis ; convertir en UTC sans les utiliser comme heure de publication. |
| `gdacs:alertlevel`, `alertscore` | `payload.alert_level`, `payload.alert_score` | Conserver séparément niveau et score. Garder le score brut si sa conversion numérique n'est pas valide ; ne pas présumer son échelle complète. |
| `gdacs:episodealertlevel`, `episodealertscore` | `payload.episode_alert_level`, `payload.episode_alert_score` | Ne pas les remplacer par les valeurs d'alerte de l'item. |
| `gdacs:iscurrent`, `gdacs:temporary` | `payload.is_current`, `payload.is_temporary` | Convertir uniquement les textes reconnus (`true`/`false`) en booléens ; conserver/rejeter explicitement une valeur inattendue. |
| `gdacs:severity` texte + `@value` + `@unit` | `payload.severity = {text, value, unit}` | Préserver les trois composants et l'unité brute. Ne pas comparer des valeurs de types ou unités différentes comme une échelle universelle. |
| `gdacs:population` texte + `@value` + `@unit` | `payload.population_impact = {text, value, unit}` | Préserver les composants ; un attribut `0` ou une unité vide ne prouve pas à lui seul l'absence d'impact. |
| `gdacs:vulnerability` texte + `@value` | `payload.vulnerability = {text, value}` | Facultatif et opaque jusqu'à confirmation de sa définition et de son échelle. |
| `gdacs:country`, `gdacs:iso3` | `payload.country_text`, `payload.iso3` | Garder le texte brut. `country` peut contenir plusieurs pays séparés par virgules, parfois avec une entrée vide ; `iso3` observé est un seul code. Ne pas fabriquer une correspondance un-à-un ni découper sans règle officielle confirmée. |
| `geo:Point/geo:lat`, `geo:Point/geo:long` | `payload.latitude`, `payload.longitude` | Deux nombres WGS84 distincts ; valider les plages latitude/longitude. |
| `georss:point` | Repli ou contrôle des coordonnées | La forme observée est `latitude longitude`. Si les deux représentations existent, les comparer ; ne pas inverser l'ordre. |
| `gdacs:bbox` | `payload.bbox` | Le commentaire XML observé indique l'ordre `lonmin lonmax latmin latmax`, différent de l'ordre courant d'autres représentations. Parser selon ce commentaire et conserver la séquence source. |
| `gdacs:cap`, `gdacs:icon`, `gdacs:glide`, `gdacs:version`, `dc:subject` | Champs de provenance facultatifs dans `payload` | Conserver les chaînes/liens utiles sans leur attribuer une sémantique non documentée. `gdacs:version` n'est pas une clé de déduplication suffisante. |
| `gdacs:resources/gdacs:resource` et ses attributs | `payload.source_resources` facultatif | Conserver les références et métadonnées d'attribution ; ne pas télécharger récursivement les liens dans le polling initial. |

### Champs requis pour produire un événement

Dans l'instantané, `eventtype`, `eventid` et `episodeid` étaient présents et non vides sur chaque item. Pour le futur connecteur, ils sont requis localement pour former une identité stable. Une date valide doit également être disponible : d'abord `datemodified`, sinon le `pubDate` de l'item. Ces observations ne constituent pas une garantie officielle de schéma.

Les informations d'impact, pays, géométrie, nom, ressources et indicateurs auxiliaires restent facultatives. Leur absence ne doit pas invalider à elle seule un item si les champs d'identité et de temps sont valides.

## 4. Temps, identité et versionnement

### Sémantique des dates

- `event_time` de premier niveau = `gdacs:datemodified`, sinon `item/pubDate`, converti en UTC avec fuseau explicite.
- `payload.published_at` conserve séparément la date de publication de l'item ; `channel/pubDate` décrit le canal et n'est pas la date de l'item.
- `fromdate`/`todate` sont conservées dans `active_from`/`active_to`. Elles ne remplacent pas `event_time` et ne prouvent pas une heure d'occurrence précise.
- Si `datemodified` est absent/invalide, essayer le `pubDate` de l'item. Si les deux sont absents ou invalides, ne pas inventer d'heure : rejeter/quarantainer l'item avec un diagnostic.
- Ne pas employer `dateadded` comme repli temporel sans décision ultérieure ; la règle acceptée par la spécification est `datemodified`, puis `pubDate`.

### Identité logique et versions

Règles proposées, conformes à la [spécification d'ingestion](phase-2-ingestion-specification.md) :

```text
logical_event_id =
  gdacs:<gdacs:eventtype>:<gdacs:eventid>:<gdacs:episodeid>

version_fingerprint =
  SHA-256(JSON canonique du contenu GDACS normalisé, dont datemodified si disponible)

event_id =
  gdacs:<gdacs:eventtype>:<gdacs:eventid>:<gdacs:episodeid>:<version_fingerprint>
```

- Une mise à jour du même épisode conserve `logical_event_id` et produit un nouvel `event_id` si `datemodified` ou le contenu normalisé change.
- Le JSON canonique doit avoir un ordre de clés et une normalisation UTC déterministes. Exclure les données volatiles du polling, comme `retrieved_at`, du fingerprint.
- Si `datemodified` manque, calculer le fingerprint à partir du contenu normalisé seul. `event_time` suit néanmoins le repli `pubDate`.
- `gdacs:version` est conservé comme donnée source facultative, mais sa sémantique exacte n'a pas été confirmée ; ne pas l'utiliser seul comme numéro de révision ou clé d'idempotence.
- Le GUID observé (`isPermaLink=false`) semblait concaténer le type et l'ID d'événement, sans l'épisode. Il n'est donc pas suffisant pour distinguer des épisodes ou des versions.
- Si l'un des trois champs d'identité manque, ne pas fabriquer un ID de remplacement à partir du titre ou du pays. Rejeter/quarantainer l'item, avec le GUID seulement comme diagnostic.

La déduplication durable sera réalisée par l'outbox SQLite et son registre d'identité conformément à la spécification. Le futur connecteur, comme les connecteurs existants, ne doit pas prétendre publier lui-même dans Kafka avant l'implémentation de cette étape.

## 5. Géographie et qualité de correspondance

Le flux observé contient à la fois `geo:Point` (latitude et longitude en éléments séparés) et GeoRSS `georss:point` (texte `latitude longitude`). `gdacs:bbox` est accompagné d'un commentaire indiquant `lonmin lonmax latmin latmax`. Ces trois formes ne doivent pas être lues avec un ordre générique unique.

Règles proposées :

1. Préférer les champs nommés `geo:lat`/`geo:long`; parser GeoRSS comme contrôle ou repli, dans l'ordre latitude puis longitude.
2. Valider les valeurs numériques et plages WGS84. En cas de divergence entre les deux points, conserver les données sources, journaliser l'anomalie et ne pas faire de correspondance spatiale précise.
3. Conserver la bbox selon l'ordre GDACS indiqué. Vérifier son interprétation, notamment pour les limites géographiques et l'antiméridien, avant de l'utiliser dans un calcul spatial.
4. Une absence ou une géométrie invalide n'empêche pas de garder l'événement : il n'y a simplement pas de jointure spatiale. Le pays peut apporter un contexte régional, pas une preuve de proximité.
5. Le flux n'indique pas dans les champs observés une précision métrique de chaque point. Ne pas traiter automatiquement le point comme un épicentre ou une position exacte. Une géométrie approximative/centroïde plafonne la confiance du rapprochement à moyenne ; bbox large ou pays seul = confiance faible/régionale.

Les seuils de correspondance sismique de 50 km et 30 minutes de la spécification sont des seuils initiaux de candidats à calibrer, non des propriétés garanties par GDACS. Une correspondance USGS–GDACS reste une association de données, pas une causalité ni une confirmation indépendante : des sources peuvent partager des données sous-jacentes.

## 6. Architecture proposée du futur connecteur

```mermaid
flowchart LR
    G[Flux GDACS RSS 2.0]
    H[HttpClient partagé<br/>timeouts, retries, Retry-After]
    X[Parsing XML par namespaces<br/>et contrôle de structure]
    N[Normalisation GDACS<br/>dates, géométrie, identités]
    V[validate_event<br/>schéma existant inchangé]
    D[(Outbox SQLite<br/>déduplication durable)]
    P[Dispatcher unique]
    K[(Kafka KRaft existant<br/>data.raw)]

    G --> H --> X --> N --> V --> D --> P --> K
```

La future classe suivra les conventions de `UsgsConnector` et `OpenMeteoConnector` : client HTTP injectable, récupération `fetch_once()`, normalisation déterministe, validation avec `validate_event` et tests sans accès réseau. `HttpClient.get_xml()` utilise déjà la bibliothèque standard `xml.etree.ElementTree` et convertit un XML mal formé en `HttpParseError`. `requests` est déjà la dépendance du client partagé ; le parsing XML ne nécessite pas de nouvelle bibliothèque.

Le connecteur GDACS et l'outbox/dispatcher ne sont pas présents à la date de cette analyse. Les connecteurs USGS et Open-Meteo actuels récupèrent et normalisent des événements mais ne publient pas dans Kafka ; aucun test de publication Kafka GDACS n'a donc été effectué ou ne doit être revendiqué.

Après approbation de l'implémentation, le périmètre minimal proposé est un nouveau `ingestion/connectors/gdacs.py` et `tests/test_gdacs_connector.py` (avec fixture XML si utile), sans changement du schéma ou des topics.

### Erreurs et champs absents

- Une erreur HTTP ou un XML mal formé doit rester explicite via le client HTTP partagé. Un document sans structure RSS/channel attendue est une réponse invalide.
- Un item isolé dépourvu d'identité ou de date exploitable doit être rejeté/quarantainé avec un log diagnostic ; les autres items valides du flux peuvent être traités.
- Les champs facultatifs vides restent absents/`null`, et ne sont pas remplacés par des valeurs métier inventées.
- Une valeur numérique non interprétable est conservée comme texte brut ou marquée invalide ; aucune unité n'est supposée.
- Les erreurs de coordonnées rendent la géométrie inutilisable, pas l'ensemble de l'événement.
- Ne pas suivre automatiquement les URLs CAP, ressources ou images pendant le polling RSS initial : cela multiplierait les appels et sort du périmètre de ce connecteur.
- Les logs doivent identifier l'item sans recopier le document entier ni des paramètres sensibles. Les identifiants GDACS ne sont pas des secrets, mais le client doit continuer à masquer les credentials éventuels dans les URL.

## 7. Tests à prévoir

Les tests existants de [USGS](../tests/test_usgs_connector.py) et [Open-Meteo](../tests/test_open_meteo_connector.py) injectent un faux client HTTP et valident le mapping, les erreurs, le versionnement et le contrat d'événement. Les tests du [client HTTP](../tests/test_http_client.py) couvrent déjà les erreurs XML mal formé. Ils ne sont pas des tests d'intégration live GDACS.

Pour le futur connecteur, ajouter des tests unitaires hors ligne avec des fixtures XML représentatives :

- parsing des namespaces et de plusieurs `<item>` ;
- mapping de `eventtype`, IDs, niveaux d'alerte, dates, impacts et URLs ;
- `datemodified` prioritaire, repli `pubDate`, rejet si les deux dates sont invalides ;
- même épisode avec contenu identique (doublon), puis révision avec fingerprint différent ;
- événement et épisode distincts partageant un type ;
- éléments facultatifs vides, notamment `eventname`, `population`, `vulnerability` et `glide` ;
- parsing WGS84/GeoRSS, ordre de bbox, coordonnées invalides ou absentes ;
- pays multi-valeurs conservés sans découpage erroné ;
- item invalide dans un flux contenant aussi des items valides ;
- validation du schéma supérieur inchangé avec `validate_event`.

Une récupération manuelle ponctuelle du flux public peut servir de smoke test après approbation, mais ne remplace pas les fixtures déterministes et ne doit pas être nécessaire à la suite CI. Aucun accès Kafka n'est requis pour les tests unitaires du connecteur.

## 8. Limites et questions à confirmer avant implémentation

1. **Taxonomie** : liste complète et sémantique officielle de `eventtype`, `alertlevel`, `alertscore` et `episodealertscore`, au-delà des valeurs de l'instantané.
2. **Version** : signification exacte de `gdacs:version` et garanties de stabilité de `eventid`, `episodeid` et `guid` au fil des révisions.
3. **Mesures** : unités, définition et échelles de `severity`, `population` et `vulnerability`, par type de catastrophe ; certaines valeurs numériques et leur texte descriptif ne coïncident pas directement.
4. **Géographie** : précision de `geo:Point`, usage éventuel comme centroïde, interprétation de bbox et comportement de ses bornes à l'antiméridien.
5. **Pays** : règles de séparation de `country` et relation entre cette liste et le seul `iso3` observé.
6. **Statut courant** : sémantique et transitions de `iscurrent=false`, et décision métier sur l'ingestion des épisodes non courants.
7. **Dates** : garanties de format/fuseau et sémantique de `datemodified` lors d'une correction ou d'un changement d'état.
8. **Usage et attribution** : aucune limite numérique n'a été trouvée ; vérifier les conditions et l'attribution applicables aux données ou ressources réutilisées au moment de l'implémentation.

Le flux est conçu pour des notifications quasi temps réel mais n'est ni garanti exhaustif ni une source d'alerte opérationnelle. AgenticStream doit présenter GDACS comme un signal d'investigation contextuel, avec provenance, date et qualité géographique visibles, et non comme une instruction de sécurité.

## Références

- [Flux RSS officiel GDACS](https://www.gdacs.org/xml/rss.xml)
- [Conditions d'utilisation et avertissement GDACS](https://www.gdacs.org/About/termofuse.aspx)
- [Spécification d'ingestion Phase 2](phase-2-ingestion-specification.md)
- Implémentations locales de référence : `ingestion/connectors/usgs.py`, `ingestion/connectors/open_meteo.py`, `ingestion/http/client.py`, `ingestion/schemas/event.py`
