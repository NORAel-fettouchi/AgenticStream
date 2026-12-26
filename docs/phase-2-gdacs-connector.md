# Connecteur GDACS — Phase 2

## État et périmètre

Le connecteur GDACS récupère le flux RSS officiel, normalise les notifications dans le schéma d'événement AgenticStream et renvoie les nouvelles versions observées. Il suit l'analyse de [phase-2-gdacs-analysis.md](phase-2-gdacs-analysis.md).

Il **ne publie pas dans Kafka**, ne modifie aucun topic et ne met pas en œuvre l'Outbox SQLite. Les événements sont affichés en JSON Lines par le CLI ; leur persistance et leur publication restent des étapes futures.

## Fonctionnement

`GdacsConnector` utilise le `HttpClient` partagé et sa méthode `get_xml()`. Les timeouts, retries réseau/HTTP, backoff avec jitter et traitement de `429`/`Retry-After` sont donc ceux du client HTTP commun. Le XML est analysé par les URI de namespace, et non par les préfixes utilisés dans le document.

Le connecteur vérifie que la réponse est un document RSS `2.0` avec un élément `channel`. Chaque `<item>` est normalisé indépendamment : un item invalide est journalisé et ignoré, tandis que les autres items valides sont traités. Une erreur de transport, de parsing XML ou de structure RSS est explicite.

`fetch_once()` renvoie les événements valides dont la version n'a pas déjà été vue par cette instance. `run_polling()` effectue le premier polling immédiatement, puis attend l'intervalle configuré entre les polls ; il renvoie les événements au fur et à mesure et accepte un `threading.Event` pour l'arrêt propre.

## Mapping des données

Les champs de premier niveau ne changent pas : `event_id`, `source`, `event_type`, `event_time`, `payload` (et `repository`, facultatif).

| Source GDACS/RSS | Champ normalisé |
|---|---|
| Constante du connecteur | `source = "gdacs"` |
| Constante du connecteur | `event_type = "disaster_notification"` |
| `gdacs:eventtype` | `payload.hazard_type_code` |
| `gdacs:eventid`, `gdacs:episodeid` | `payload.gdacs_event_id`, `payload.gdacs_episode_id` |
| `item/title`, `description`, `link`, `guid` | `payload.title`, `description`, `source_url`, `source_guid` |
| `guid@isPermaLink` | `payload.guid_is_permalink` (booléen si la valeur est reconnue) |
| `gdacs:eventname`, `alertlevel`, `alertscore` | `event_name`, `alert_level`, `alert_score` |
| `gdacs:episodealertlevel`, `episodealertscore` | `episode_alert_level`, `episode_alert_score` |
| `item/pubDate`, `gdacs:datemodified`, `dateadded` | `published_at`, `source_updated_at`, `source_added_at` |
| `gdacs:fromdate`, `gdacs:todate` | `active_from`, `active_to` |
| `gdacs:iscurrent`, `gdacs:temporary` | `is_current`, `is_temporary` ; les valeurs booléennes inconnues sont conservées dans les champs `*_raw` et ne filtrent pas l'item |
| `gdacs:severity`, `population`, `vulnerability` | Objets facultatifs préservant le texte source et les attributs `value`/`unit` présents |
| `gdacs:country`, `iso3` | `country_text`, `iso3` ; le texte pays reste intact, sans découpage heuristique |
| `geo:Point/geo:lat`, `geo:Point/geo:long` | `latitude`, `longitude` en WGS84 |
| `georss:point` | Repli de coordonnées, interprété dans l'ordre latitude puis longitude |
| `gdacs:bbox` | `bbox`, liste conservée dans l'ordre GDACS `lonmin, lonmax, latmin, latmax` |
| `gdacs:cap`, `icon`, `glide`, `version`, `dc:subject` | Métadonnées de provenance facultatives |
| `gdacs:resources/gdacs:resource` | `source_resources`, avec attributs et éléments imbriqués présents |

Les éléments facultatifs absents ou vides ne sont pas remplacés par des valeurs inventées. Les scores et mesures sont conservés comme chaînes source : aucune échelle ou unité universelle n'est supposée.

### Temps et versionnement

- `event_time` est `gdacs:datemodified`, sinon `pubDate` de l'item. `channel/pubDate` n'est pas utilisé comme date d'événement.
- `published_at`, `source_updated_at`, `active_from` et `active_to` restent des champs distincts. Les dates reconnues sont converties en UTC et formatées ISO 8601 avec `Z`.
- Si `datemodified` est absent ou invalide, le connecteur essaie `pubDate`. Si aucune date valide n'existe, l'item est ignoré avec un diagnostic ; aucune date n'est fabriquée.
- Identité logique : `gdacs:<hazard_type_code>:<gdacs_event_id>:<gdacs_episode_id>`.
- `version_fingerprint` est le SHA-256 du JSON canonique de `event_time` et du payload normalisé, sans `retrieved_at`.
- `event_id` est `<logical_event_id>:<version_fingerprint>`. Une mise à jour du contenu ou de `datemodified` crée donc une version différente du même événement logique.

### Géométrie

Lorsque `geo:Point` et GeoRSS sont tous deux valides et identiques, le point normalisé est mis dans `latitude`/`longitude`. Si un seul point est valide, il sert de repli. Si les deux points divergent, leurs données source sont conservées et les coordonnées normalisées sont omises pour éviter une correspondance spatiale trompeuse. Une bbox invalide est conservée dans `source_bbox` et n'invalide pas l'événement.

## Configuration

Le connecteur ne nécessite pas de nouvelle dépendance : `xml.etree.ElementTree` appartient à la bibliothèque standard ; le client partagé utilise déjà `requests`.

| Paramètre | Défaut | Description |
|---|---:|---|
| `GDACS_FEED_URL` | `https://www.gdacs.org/xml/rss.xml` | URL RSS ; peut aussi être remplacée par `--feed-url`. |
| `GDACS_POLL_INTERVAL_SECONDS` | `600` | Intervalle entre les polls ; peut aussi être remplacé par `--poll-interval`. Doit être fini et strictement positif. |
| `HTTP_CONNECT_TIMEOUT_SECONDS` | `5` s | Timeout de connexion du client HTTP partagé. |
| `HTTP_READ_TIMEOUT_SECONDS` | `20` s | Timeout de lecture du client HTTP partagé. |
| `HTTP_MAX_ATTEMPTS` | `5` | Nombre maximal de tentatives du client HTTP partagé. |
| `HTTP_BACKOFF_BASE_SECONDS` | `1` s | Base du backoff exponentiel avec jitter. |
| `HTTP_BACKOFF_MAX_SECONDS` | `30` s | Plafond du backoff hors `Retry-After`. |

Le flux peut être remplacé pour les tests ou une installation contrôlée. Ne mettez pas de credential dans une URL de production ; les logs du connecteur n'enregistrent pas l'URL complète.

## Exécution

Depuis la racine du dépôt, dans PowerShell :

```powershell
.\.venv\Scripts\Activate.ps1
python -m ingestion.connectors.gdacs --once
```

La commande effectue une requête, puis affiche chaque événement normalisé sur une ligne JSON. Elle ne requiert pas Kafka. Une exécution réseau réelle interroge le service public GDACS ; elle n'est pas nécessaire pour les tests.

Pour le polling continu, arrêté avec `Ctrl+C` :

```powershell
python -m ingestion.connectors.gdacs
```

Exemple de configuration PowerShell :

```powershell
$env:GDACS_POLL_INTERVAL_SECONDS = "600"
$env:GDACS_FEED_URL = "https://www.gdacs.org/xml/rss.xml"
python -m ingestion.connectors.gdacs --once
```

Les arguments `--feed-url` et `--poll-interval` remplacent les valeurs d'environnement correspondantes.

## Tests

Les tests utilisent des documents XML locaux, un faux client HTTP et aucun accès à GDACS ou Kafka.

```powershell
python -m pytest -q tests\test_gdacs_connector.py
python -m pytest -q
python -m pip check
```

Résultats exécutés avec le Python du virtualenv du projet :

- Tests GDACS : **36 passed**.
- Suite complète : **179 passed**.
- `pip check` : **No broken requirements found**.

Les tests couvrent les namespaces indépendamment des préfixes, le mapping, dates et repli, géométrie, champs facultatifs, IDs/fingerprints, doublons, item invalide dans un flux valide, erreurs HTTP/XML, polling, arrêt et validation par le schéma commun. Aucun de ces résultats ne constitue un test live de l'API ou une preuve de publication Kafka.

## Limites connues et prochaines étapes

- Le cache de déduplication est en mémoire, limité à 50 000 versions et à une rétention de huit jours. Il est perdu au redémarrage et ne remplace pas l'Outbox SQLite ni son registre durable.
- Les erreurs d'item sont ignorées après journalisation ; il n'existe pas encore de file de quarantaine persistante.
- Les rapprochements de géométrie, seuils spatiaux, qualité des points et fuseaux des sources doivent être évalués en aval ; le connecteur ne déclare pas qu'un point est un épicentre précis.
- Le connecteur ne suit pas les URLs CAP ou ressources et ne publie rien dans Kafka.
- Les conditions GDACS indiquent que ses notifications sont indicatives, peuvent être incomplètes ou erronées et ne remplacent pas les autorités locales ou nationales. L'intervalle de 600 secondes est le défaut du projet, pas une limite officielle publiée par GDACS.

Étapes suivantes, sans changement de schéma ou de topics : intégrer les événements normalisés à l'Outbox SQLite transactionnelle et au dispatcher unique, puis vérifier séparément la publication vers `data.raw`. Une éventuelle smoke test live devra rester distincte des tests unitaires hors ligne.

## Références

- [Flux RSS officiel GDACS](https://www.gdacs.org/xml/rss.xml)
- [Analyse technique GDACS](phase-2-gdacs-analysis.md)
- [Conditions d'utilisation GDACS](https://www.gdacs.org/About/termofuse.aspx)
