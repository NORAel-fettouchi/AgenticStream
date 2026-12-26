# Phase 2 — SQLite Transactional Outbox

## Pourquoi l'Outbox

Avant cette étape, l'ingestion unifiée publiait directement chaque événement vers Kafka. Une panne entre la collecte et l'accusé Kafka pouvait perdre l'événement après que le connecteur l'avait retourné.

L'Outbox enregistre maintenant chaque événement validé dans SQLite avec le statut `PENDING` avant tout envoi Kafka. Un échec ou un arrêt laisse l'enregistrement récupérable au prochain cycle ou au redémarrage. Cette garantie est **at-least-once**, pas exactly-once : un crash après l'acceptation par Kafka mais avant le passage de la ligne à `PUBLISHED` peut provoquer une republication du même `event_id`.

## Architecture et fonctionnement

```mermaid
flowchart LR
    U[Connecteurs USGS / Open-Meteo / GDACS]
    V[Schéma commun<br/>validation et sérialisation]
    D[(SQLite Outbox<br/>WAL + contraintes uniques)]
    L[Verrou exclusif<br/>dispatcher unique]
    P[KafkaEventPublisher]
    K[(Kafka KRaft<br/>data.raw)]

    U --> V --> D
    D --> L --> P --> K
    P -->|accusé Kafka| D
    P -->|échec + backoff| D
```

1. Les connecteurs gardent leur logique existante : récupèrent, normalisent et renvoient des événements.
2. `OutboxStore.enqueue()` valide et sérialise l'événement, puis l'insère en `PENDING` dans une courte transaction `BEGIN IMMEDIATE`.
3. `event_id` et `(source, logical_event_id, version_fingerprint)` ont chacun une contrainte unique. Une nouvelle insertion de la même version est ignorée ; un conflit entre identités incohérentes est signalé.
4. Un verrou de fichier OS exclusif empêche deux dispatchers d'envoyer en parallèle. Le verrou est conservé durant l'exécution et le système le libère à la fermeture du processus.
5. `OutboxDispatcher` lit les lignes `PENDING` échues, publie avec `KafkaEventPublisher`, puis inscrit l'accusé et `PUBLISHED` dans SQLite seulement après confirmation.
6. En cas d'échec de livraison, le statut reste `PENDING`; le compteur, le dernier message d'erreur et la prochaine échéance sont persistés. Le délai utilise un backoff exponentiel borné avec jitter.
7. Au redémarrage, toutes les lignes encore `PENDING` sont relues. Les lignes publiées et leur corps JSON sont conservés ; aucune purge automatique n'est effectuée.

Les écritures SQLite utilisent WAL, un `busy_timeout` configurable et des transactions courtes. Aucun appel réseau ni attente Kafka ne se produit à l'intérieur d'une transaction SQLite.

## Structure de la base

La table `outbox_events` contient notamment :

| Colonne | Rôle |
|---|---|
| `id` | Ordre d'insertion local, utilisé pour une lecture stable. |
| `event_id` | Identifiant de version unique et stable. |
| `source` | Source de l'événement. |
| `logical_event_id` | Identité de l'événement sous-jacent. |
| `version_fingerprint` | Fingerprint de version. |
| `event_json` | Corps validé nécessaire à une future publication/reprise. Conservé après publication dans cette version. |
| `status` | `PENDING` ou `PUBLISHED`. |
| `attempts`, `next_attempt_at`, `last_error` | État durable des nouvelles tentatives. |
| `created_at`, `published_at` | Horodatages UTC de l'Outbox. |
| `kafka_topic`, `kafka_partition`, `kafka_offset` | Métadonnées de l'accusé Kafka confirmé. |

Le statut `PENDING` est la source de vérité pour la reprise. Il n'y a pas de statut de claim intermédiaire : l'exclusivité du dispatcher est assurée au niveau du fichier de verrou.

## Configuration

SQLite provient de la bibliothèque standard Python ; aucune dépendance n'a été ajoutée.

| Variable | Défaut | Description |
|---|---|---|
| `AGENTICSTREAM_OUTBOX_PATH` | `<racine-du-projet>/storage/data/agenticstream-outbox.sqlite3` | Chemin personnalisé du fichier SQLite. |
| `OUTBOX_BUSY_TIMEOUT_MS` | `5000` | Durée maximale d'attente SQLite pour un verrou d'écriture, en millisecondes. |

Le répertoire `storage/data/` est déjà exclu de Git par `.gitignore`. Le fichier de verrou du dispatcher est placé à côté de la base et bénéficie de la même exclusion avec le chemin par défaut. Un chemin personnalisé doit être placé dans un répertoire local approprié et exclu de Git.

Dans PowerShell, les variables doivent être définies dans la session qui démarre Python ; Python ne charge pas automatiquement `.env` :

```powershell
$env:AGENTICSTREAM_OUTBOX_PATH = "storage\data\agenticstream-outbox.sqlite3"
$env:OUTBOX_BUSY_TIMEOUT_MS = "5000"
```

Le délai de retry initial est d'une seconde, doublé à chaque tentative jusqu'à un plafond de 300 secondes, avec jitter. Il est actuellement défini par les constantes du dispatcher et n'a pas de variable d'environnement.

## Lancement et vérification

Depuis la racine du dépôt :

```powershell
.\.venv\Scripts\Activate.ps1
docker compose up -d
$env:OPEN_METEO_LOCATIONS = '[{"location_id":"rabat","latitude":34.02,"longitude":-6.84,"name":"Rabat"}]'
python -m ingestion.producers.unified_ingestion --once
```

Le mode `--once` collecte chaque source configurée, insère les nouvelles versions et tente une fois de dispatcher toutes les lignes dues. Si Kafka est indisponible, les lignes restent `PENDING` et seront retentées lors de la prochaine exécution ; cette commande ne dort pas jusqu'au retry suivant.

Mode continu, avec retry aux échéances persistées et polling indépendant par source :

```powershell
python -m ingestion.producers.unified_ingestion
```

Arrêter avec `Ctrl+C`. Le verrou est libéré et les lignes restantes demeurent dans SQLite.

Vérifier Kafka avec les commandes existantes :

```powershell
docker compose ps -a
docker compose exec -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic data.raw
```

Consulter les nombres de lignes en attente/publiées dans SQLite :

```powershell
python -c "import os, sqlite3; p=os.getenv('AGENTICSTREAM_OUTBOX_PATH', r'storage\data\agenticstream-outbox.sqlite3'); c=sqlite3.connect(p); print(c.execute('SELECT status, COUNT(*) FROM outbox_events GROUP BY status').fetchall()); c.close()"
```

Les tests utilisent une base temporaire, des connecteurs factices et un faux publisher, sans API externe ni Kafka réel :

```powershell
python -m pytest -q tests\test_sqlite_outbox.py tests\test_unified_ingestion.py tests\test_producer.py
python -m pytest -q
python -m pip check
```

## Tests exécutés

- Insertion persistante, mode WAL et `busy_timeout`.
- Déduplication idempotente, y compris après publication, et détection de conflit d'identité.
- Lecture ordonnée des événements échus, tentatives persistées et backoff.
- Accusé Kafka simulé, métadonnées conservées et statut `PUBLISHED`.
- Échec Kafka simulé, événement conservé en `PENDING` puis republication lors de l'échéance.
- Redémarrage simulé avec reprise des lignes pendantes et exclusivité du verrou.
- Intégration à l'ingestion unifiée, isolation des erreurs de source/livraison, mode continu et fermeture des ressources.

- Tests ciblés Outbox, ingestion et publisher : **29 passed**.
- Suite complète : **203 passed**.
- `pip check` : **No broken requirements found**.

Les tests n'effectuent ni appel API réel ni publication sur un broker réel.

## Limites et prochaines étapes

- La livraison est at-least-once. Si Kafka accepte un message mais que le processus s'arrête avant `mark_published`, le message sera renvoyé au redémarrage. Les consommateurs aval doivent dédupliquer par `event_id`.
- Les événements `PUBLISHED`, leurs corps et leurs métadonnées ne sont pas purgés automatiquement. Il faudra mesurer la croissance du fichier avant de concevoir une rétention ; les identifiants de déduplication devront être conservés durablement si le corps est un jour supprimé.
- Le dispatcher traite des batches de taille bornée en ordre d'insertion. Une panne sur un élément ne bloque pas les autres du batch ; le backlog est repris ensuite.
- SQLite est prévu pour cette installation locale à faible volume. WAL n'est pas une solution de stockage partagé multi-hôte.
- Une corruption ou une erreur de base est signalée explicitement ; aucun fallback vers une publication directe Kafka n'est tenté.
- L'Outbox ne garantit pas une transaction atomique entre SQLite et Kafka. Elle réduit le risque de perte et rend les reprises explicites sans revendiquer exactly-once.

Étape suivante : valider les volumes/rétentions en exécution contrôlée, puis commencer séparément l'intégration Flink sans changer le schéma ou les topics existants.
