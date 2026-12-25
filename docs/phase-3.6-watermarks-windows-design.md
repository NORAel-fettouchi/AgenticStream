# Phase 3.6 — Watermarks et fenêtres event-time

## Conception retenue

La source Kafka reste sans watermarks. Le job valide et normalise d'abord les
messages, puis route les événements par source. Seule la branche USGS reçoit
un timestamp assigner et une stratégie de watermarks; GDACS et Open-Meteo ne
peuvent donc pas faire avancer le temps event-time des séismes observés.

```mermaid
flowchart LR
    K[Kafka data.raw] --> P[Parser JSON et event_time]
    P -->|USGS valide et coordonnées WGS84 valides| U[USGS watermark, 5 min de désordre]
    U --> W[Fenêtre tumbling 5 min par cellule]
    W --> C[Compte d'événements par cellule]
    W -->|Side output tardif| L[Log LATE_USGS_EVENT]
    P -->|GDACS / Open-Meteo| O[Logs VALID_EVENT, sans watermark USGS]
    P -->|Enveloppe ou coordonnées invalides| R[Log REJECTED_EVENT]
```

Le job reste à parallélisme `1`. Il ne crée aucun topic, sink Kafka, DLQ ou
infrastructure supplémentaire.

## Watermarks et séparation des sources

La branche USGS utilise `event_time.epoch_millis`, dérivé du `event_time`
normalisé UTC par la Phase 3.5. Sa stratégie est le bounded out-of-orderness
PyFlink avec une tolérance initiale de **300 secondes**. Le watermark candidat
correspond au maximum des timestamps USGS observés moins cette tolérance et
un milliseconde.

Les événements tardifs sont considérés tels lorsque le watermark atteint ou
dépasse le timestamp maximal de leur fenêtre. Le désordre qui reste dans une
fenêtre encore ouverte n'est pas rejeté. L'allowed lateness est explicitement
nul : un événement reçu après fermeture est envoyé à `LATE_USGS_EVENT`, avec
son identifiant, sa zone, son timestamp et l'événement d'origine. Il n'est pas
supprimé silencieusement ni persisté dans une DLQ.

La stratégie applique `with_idleness()` avec une valeur initiale de **120
secondes**, soit deux fois la cadence de polling USGS documentée (60 secondes).
Comme l'API KafkaSource utilisée ne porte pas cette stratégie par partition
après le routage, l'idleness est appliquée à l'entrée de la branche USGS.
Avec le parallélisme actuel, elle marque cette entrée inactive lorsqu'aucun
événement USGS n'y arrive; elle ne force pas l'avancement du temps pendant un
silence complet de la source. Une supervision plus fine de chacune des trois
partitions Kafka demanderait un parallélisme/source adaptés et une validation
distincte.

GDACS reste dans sa branche de notifications : son `event_time` représente
une mise à jour ou publication, pas forcément l'occurrence du phénomène.
Open-Meteo reste dans sa branche de prévisions. Même si son `event_time` est
futur, il n'est pas fourni au timestamp assigner USGS et ne peut pas fermer
une fenêtre de séisme.

## Fenêtre géographique USGS

Les événements USGS sont agrégés dans des fenêtres tumbling de **5 minutes**
alignées sur l'epoch UTC. Chaque événement est affecté à une cellule
approximative de latitude/longitude de **1 degré** :

- latitude 40.7, longitude -73.9 → `lat_40_lon_-74`;
- les valeurs négatives utilisent `floor`, et +180° est normalisé vers -180°
  pour l'identifiant de cellule.

L'agrégation compte les séismes par cellule. Elle utilise la réduction
incrémentale Flink, qui garde un compteur et un événement représentatif par
clé/fenêtre au lieu de mettre en mémoire tous les événements. Le side output
des événements tardifs conserve le record complet d'origine.

Exemple de sortie :

```json
{
  "source": "usgs",
  "event_type": "earthquake_count_by_zone",
  "zone_id": "lat_40_lon_-74",
  "window_start_utc": "2026-12-25T13:00:00.000Z",
  "window_end_utc_exclusive": "2026-12-25T13:05:00.000Z",
  "event_count": 2
}
```

Les agrégats et les événements tardifs sont écrits dans les logs Flink sous
`USGS_WINDOW_COUNT` et `LATE_USGS_EVENT`; aucun message Kafka n'est publié par
ce job. Les événements valides GDACS/Open-Meteo continuent d'apparaître sous
`VALID_EVENT`.

## Configuration

Les variables suivantes sont lues au démarrage; les valeurs invalides font
échouer explicitement la configuration :

| Variable | Défaut | Rôle |
| --- | ---: | --- |
| `USGS_OUT_OF_ORDER_SECONDS` | `300` | Tolérance de désordre USGS. |
| `USGS_IDLE_TIMEOUT_SECONDS` | `120` | Délai avant de marquer l'entrée USGS inactive. |
| `USGS_WINDOW_MINUTES` | `5` | Durée de la fenêtre tumbling. |
| `USGS_GEO_CELL_DEGREES` | `1.0` | Taille de la cellule géographique approximative. |
| `AGENTICSTREAM_FLINK_GROUP_ID` | `agenticstream-flink-smoke` | Groupe Kafka du job. |
| `AGENTICSTREAM_KAFKA_STARTING_OFFSETS` | `earliest` | `earliest` ou `latest`. |
| `AGENTICSTREAM_KAFKA_BOUNDED` | `false` | `true` borne la lecture au dernier offset observé au démarrage. |

Le broker et topic restent `kafka:19092` et `data.raw`. En mode normal, le job
est continu. Le mode borné est utile pour parcourir les offsets retenus et
quitter; il ne change pas le watermark de fin émis par une source bornée.

## API PyFlink vérifiées

Dans l'image existante `agenticstream-pyflink-runtime:2.3.1`, les imports et
signatures suivants ont été vérifiés : `WatermarkStrategy.for_bounded_out_of_orderness`,
`with_idleness`, `with_timestamp_assigner`, `TumblingEventTimeWindows`,
`WindowedStream.allowed_lateness`, `side_output_late_data`, `DataStream.get_side_output`,
`WindowedStream.reduce`, `ProcessWindowFunction`, `ReduceFunction`, `OutputTag`,
`Duration` et `Time`. Le job utilise le connecteur Kafka déjà présent dans
l'image; ni PyFlink, ni JAR, ni dépendance host ne sont ajoutés.

## Exécution et tests

Depuis la racine du dépôt, tests et validation :

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\test_flink_event_windows.py
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m py_compile streaming\usgs_event_windows.py streaming\flink_window_functions.py streaming\jobs\kafka_source_smoke.py
git diff --check
```

Exemple de lancement continu dans le réseau Docker existant :

```powershell
$streamingPath = (Resolve-Path .\streaming).Path
$ingestionPath = (Resolve-Path .\ingestion).Path
docker run --rm --network agenticstream_default `
  --mount "type=bind,source=$streamingPath,target=/opt/agenticstream/streaming,readonly" `
  --mount "type=bind,source=$ingestionPath,target=/opt/agenticstream/ingestion,readonly" `
  --workdir /opt/agenticstream `
  --env PYTHONPATH=/opt/agenticstream `
  --env AGENTICSTREAM_FLINK_GROUP_ID=agenticstream-flink-smoke `
  --env AGENTICSTREAM_KAFKA_STARTING_OFFSETS=earliest `
  --env AGENTICSTREAM_KAFKA_BOUNDED=false `
  --entrypoint python agenticstream-pyflink-runtime:2.3.1 `
  -u /opt/agenticstream/streaming/jobs/kafka_source_smoke.py
```

`Ctrl+C` arrête cette exécution. Pour un parcours borné, définir
`AGENTICSTREAM_KAFKA_BOUNDED=true`; le job consomme alors jusqu'à
`KafkaOffsetsInitializer.latest()` évalué au démarrage.

## Résultats observés pendant cette phase

- Tests ciblés parser, event-time et fenêtres : **65 passed**.
- Suite complète pytest : **268 passed**.
- `pip check` : **No broken requirements found**.
- Compilation Python des modules modifiés : réussie.
- `git diff --check` et vérification des espaces des fichiers créés : réussis.
- Imports/API PyFlink 2.3.1, dont side output et réduction incrémentale :
  vérifiés dans l'image Docker.
- Intégration réelle Kafka → PyFlink : réussie sur le réseau
  `agenticstream_default`. Deux événements dans la cellule `lat_40_lon_-74`
  ont produit `event_count: 2` pour leur fenêtre UTC de 5 minutes. Un événement
  réordonné après la fermeture a été observé sous `LATE_USGS_EVENT`.
- Un forecast Open-Meteo daté de 2099 a été lu avant la progression USGS;
  aucune fenêtre USGS ne s'est fermée avant le timestamp USGS suivant.
- Les messages synthétiques de vérification restent dans `data.raw` sous les
  identifiants `phase36-37e1ee3e89` et `phase36-reducer-check`; ils n'ont pas
  été supprimés. Aucun volume Kafka n'a été touché.
- Après l'intégration, le healthcheck Docker du broker a signalé
  `unhealthy` avec des timeouts de 10 secondes. Le broker n'a pas été
  redémarré; cet état doit être vérifié avant une nouvelle intégration.

## Limites et étapes suivantes

- La grille en degrés est une agrégation grossière : sa surface varie avec la
  latitude et elle n'est pas une géohash ni une distance géodésique.
- L'idleness est évaluée après routage; elle n'est pas une métrique d'activité
  individuelle des partitions Kafka.
- Une source USGS silencieuse ne fait pas avancer le watermark; aucune fenêtre
  ne peut alors se fermer sur la seule horloge murale.
- L'état de fenêtre n'est pas checkpointé dans cette phase. Une panne peut
  donc entraîner une relecture selon le groupe et les offsets configurés.
- Les agrégats et rejets tardifs ne sont pas persistés. Les checkpoints,
  sinks, métriques durables, gestion d'état et tests de reprise restent des
  étapes distinctes.
