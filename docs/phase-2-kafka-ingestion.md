# Phase 2 — Ingestion unifiée vers Kafka

## État

L'application unifiée collecte les versions normalisées retournées par les connecteurs USGS, Open-Meteo et GDACS, les enregistre d'abord dans l'Outbox SQLite transactionnelle, puis les publie dans le topic Kafka existant `data.raw`. Elle réutilise le schéma commun et le publisher de [sample_producer.py](../ingestion/producers/sample_producer.py). Le fonctionnement de l'Outbox est détaillé dans [phase-2-sqlite-outbox.md](phase-2-sqlite-outbox.md).

Cette étape ne modifie ni les topics, ni le schéma, ni Docker Compose. Elle n'implémente pas Flink, les agents ou le stockage historique.

## Architecture et flux

```mermaid
flowchart LR
    U[USGS Connector]
    O[Open-Meteo Connector]
    G[GDACS Connector]
    S[Ordonnanceur séquentiel<br/>intervalles indépendants]
    F[fetch_once par source<br/>normalisation existante]
    V[serialize_event<br/>validation du schéma]
    D[(SQLite Outbox<br/>WAL + déduplication)]
    P[Dispatcher unique<br/>KafkaEventPublisher]
    K[(Kafka KRaft<br/>data.raw)]

    U --> S
    O --> S
    G --> S
    S --> F --> V --> D --> P --> K
    P -->|accusé confirmé| D
```

Au démarrage, chaque connecteur est initialisé indépendamment. Une configuration source invalide désactive cette source avec un message explicite sans empêcher les autres de fonctionner. La première collecte a lieu immédiatement.

En mode continu, une boucle légère et séquentielle appelle `fetch_once()` pour chaque source arrivée à échéance, selon son propre `poll_interval_seconds`. Les événements validés sont durablement mis en attente dans SQLite avant leur publication. Après accusé Kafka confirmé, la ligne passe à `PUBLISHED`; en cas d'échec, elle reste `PENDING` avec une nouvelle échéance de retry. Une erreur de source ou d'événement est journalisée et les autres sources/événements continuent. Les logs donnent les comptes collectés, mis en attente, publiés, en erreur et les durées par cycle.

### Publisher Kafka partagé

`KafkaEventPublisher` se trouve dans `sample_producer.py` et est utilisé par les deux CLI. La configuration conserve `enable.idempotence=True` et `acks=all`. `serialize_event()` valide l'événement et assure la sérialisation JSON avant toute publication.

La clé Kafka est `payload.logical_event_id` lorsqu'elle est une chaîne non vide : les versions d'un même événement logique vont ainsi dans la même partition. À défaut, la clé est l'`event_id` stable de la version. Le publisher attend le callback de livraison et signale les erreurs ou expirations de délai. Les messages sont flushés individuellement pour confirmer la livraison ; `close()` effectue un dernier flush. Le producteur `confluent_kafka.Producer` ne fournit pas d'API `close()` distincte. Un seul dispatcher est autorisé par un verrou exclusif de fichier.

Le flag `--malformed` du producteur d'exemple est conservé pour les tests du consumer ; il publie volontairement un message JSON invalide et n'est pas utilisé par l'ingestion unifiée.

## Configuration

L'environnement virtuel du projet doit être actif, et Kafka doit être joignable. Le fichier `.env.example` configure Docker et indique que Python **ne charge pas automatiquement** ce fichier. Dans PowerShell, les variables nécessaires à Python doivent donc être définies dans la session qui lance la commande.

| Variable | Source | Défaut / exigence |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `ingestion/config.py` | `127.0.0.1:9092` |
| `USGS_FEED_URL` | Connecteur USGS | Flux `all_hour.geojson` officiel |
| `USGS_POLL_INTERVAL_SECONDS` | Connecteur USGS | `60` secondes |
| `OPEN_METEO_LOCATIONS` | Connecteur Open-Meteo | **Obligatoire** : tableau JSON non vide ; chaque élément requiert `location_id`, `latitude`, `longitude`, `name` est facultatif |
| `OPEN_METEO_POLL_INTERVAL_SECONDS` | Connecteur Open-Meteo | `900` secondes |
| `GDACS_FEED_URL` | Connecteur GDACS | `https://www.gdacs.org/xml/rss.xml` |
| `GDACS_POLL_INTERVAL_SECONDS` | Connecteur GDACS | `600` secondes |
| `AGENTICSTREAM_OUTBOX_PATH` | Outbox SQLite | `<racine-du-projet>/storage/data/agenticstream-outbox.sqlite3` |
| `OUTBOX_BUSY_TIMEOUT_MS` | Outbox SQLite | `5000` millisecondes |
| `HTTP_CONNECT_TIMEOUT_SECONDS` | Client HTTP partagé | `5` secondes |
| `HTTP_READ_TIMEOUT_SECONDS` | Client HTTP partagé | `20` secondes |
| `HTTP_MAX_ATTEMPTS` | Client HTTP partagé | `5` |
| `HTTP_BACKOFF_BASE_SECONDS` | Client HTTP partagé | `1` seconde |
| `HTTP_BACKOFF_MAX_SECONDS` | Client HTTP partagé | `30` secondes |

Les deux connecteurs qui exigent une localisation sont configurés via variables d'environnement plutôt que par des valeurs implicites. Exemple PowerShell avec un point de test approximatif à Rabat :

```powershell
$env:OPEN_METEO_LOCATIONS = '[{"location_id":"rabat","latitude":34.02,"longitude":-6.84,"name":"Rabat"}]'
```

En l'absence de `OPEN_METEO_LOCATIONS`, seul Open-Meteo est désactivé ; USGS et GDACS peuvent continuer. Les API de ces trois sources n'exigent pas de clé pour les appels configurés ici. Aucune clé secrète n'est nécessaire ni enregistrée par l'application.

## Exécution

Depuis la racine du dépôt, dans PowerShell :

```powershell
.\.venv\Scripts\Activate.ps1
docker compose up -d
```

Configurer ensuite Open-Meteo et lancer une collecte unique :

```powershell
$env:OPEN_METEO_LOCATIONS = '[{"location_id":"rabat","latitude":34.02,"longitude":-6.84,"name":"Rabat"}]'
python -m ingestion.producers.unified_ingestion --once
```

Le mode `--once` tente chaque source configurée une fois, publie ses événements valides et quitte. Le mode continu respecte les intervalles propres aux connecteurs et s'arrête avec `Ctrl+C` :

```powershell
python -m ingestion.producers.unified_ingestion
```

Le producteur d'exemple reste disponible :

```powershell
python -m ingestion.producers.sample_producer --count 2
python -m ingestion.producers.sample_producer --malformed
```

## Vérifier Kafka

La commande unifiée vérifie au démarrage que `data.raw` existe et échoue explicitement si le broker ou le topic est indisponible.

Pour contrôler les topics et la configuration du topic :

```powershell
docker compose ps -a
docker compose exec -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
docker compose exec -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic data.raw
```

Dans une autre fenêtre PowerShell, démarrer le consumer existant pour observer les messages :

```powershell
.\.venv\Scripts\Activate.ps1
python -m ingestion.consumers.raw_consumer
```

Cette vérification en direct nécessite Kafka et des appels aux API ; elle n'a pas été exécutée comme test de cette livraison.

## Tests et vérifications

Les tests de publisher et d'orchestration utilisent des événements valides, de faux connecteurs et un faux producteur Kafka. Ils ne requièrent ni API externe ni broker réel.

```powershell
python -m pytest -q tests\test_producer.py tests\test_unified_ingestion.py tests\test_sqlite_outbox.py
python -m pytest -q
python -m pip check
```

Résultats exécutés avec Python 3.11 du virtualenv :

- Tests ciblés publisher/Outbox/orchestrateur : **29 passed**.
- Suite complète : **203 passed**.
- `pip check` : **No broken requirements found**.
- Le test du mode `--once` remplace connecteurs et producteur par des mocks, et vérifie la livraison et la fermeture des ressources sans réseau.

Les tests couvrent la validation avant publication, clé Kafka, erreurs de livraison, collecte multi-source, isolation des échecs, source Open-Meteo non configurée, cadence individuelle, mode unique et nettoyage des ressources. Le test existant de round-trip librdkafka avec broker mocké reste conservé.

## Gestion des erreurs et limites

- Une erreur de configuration d'un connecteur désactive seulement cette source. Si aucune source ne peut être initialisée, le programme quitte avec un code non nul.
- Les erreurs HTTP et erreurs de parsing restent explicites dans les connecteurs ; l'orchestrateur les journalise par source et continue les autres.
- Les événements sont validés avant `produce()`. Une erreur de validation, de file Kafka ou d'accusé de livraison est journalisée et ne stoppe pas les autres événements.
- L'ordonnanceur est séquentiel : un appel HTTP lent ou une collecte Open-Meteo avec beaucoup de lieux peut retarder les sources suivantes. Les timeouts et retries HTTP bornés limitent cette attente ; aucun thread ou service supplémentaire n'est ajouté.
- L'attente d'accusé et le flush par message favorisent la simplicité et les erreurs de livraison explicites, mais réduisent le débit par rapport à un publisher batché. Cela convient à cette phase académique à faible volume ; un batching devra être mesuré et testé avant toute optimisation.
- L'idempotence Kafka protège les retries du producteur dans les garanties Kafka configurées ; elle ne constitue pas une déduplication durable applicative ni une livraison exactly-once entre redémarrages.
- L'Outbox conserve les événements en attente après une erreur et reprend les lignes `PENDING` au redémarrage. Sa livraison est at-least-once ; un crash après l'accusé Kafka mais avant l'écriture SQLite peut produire un renvoi. Les caches de déduplication des connecteurs restent en mémoire.
- Les événements Open-Meteo restent des prévisions modélisées ; les rapprochements et traitements Flink sont hors périmètre.
- Aucun test live de publication vers Kafka ou d'appel effectif aux trois API n'est revendiqué.

## Prochaines étapes

1. Déployer et vérifier cette collecte à faible volume sur `data.raw`.
2. Mesurer les durées et volumes observés, en particulier selon le nombre de lieux Open-Meteo.
3. Mesurer la croissance de la base et définir une politique de rétention sans perdre le registre d'identités.
4. Valider ensuite le flux entrant avant de commencer les traitements Flink.
