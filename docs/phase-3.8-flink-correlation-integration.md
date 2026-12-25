# Phase 3.8 — Intégration Flink de la corrélation inter-sources

## 1. Objectif de la Phase 3.8

Intégrer le moteur de corrélation déterministe USGS ↔ GDACS développé lors de
la Phase 3.7 dans le pipeline de traitement temps réel Apache Flink (PyFlink
2.3.1).

Le job lit les événements normalisés depuis le topic Kafka `data.raw`,
identifie les événements USGS `earthquake_observed` et GDACS
`disaster_notification`, les met en corrélation via le moteur Phase 3.7, et
publie les résultats dans le topic Kafka existant `data.features`.

L'architecture existante est préservée : le job Phase 3.6
(`streaming/jobs/kafka_source_smoke.py`) reste inchangé et continue de
fonctionner indépendamment.

## 2. Architecture avant / après

### Avant (fin de Phase 3.7)

```
Kafka data.raw
  └─> parsing / validation / event-time (job Phase 3.6)
       └─> USGS fenêtres tumbling (pas de corrélation)
       └─> moteur de corrélation Phase 3.7 disponible, mais non appelé par Flink
```

### Après (Phase 3.8)

```
Kafka data.raw
  └─> parsing / validation
       ├─> job Phase 3.6 (USGS fenêtres) — inchangé
       └─> job Phase 3.8 (corrélation USGS ↔ GDACS)
            ├─> filtre USGS earthquake_observed
            ├─> filtre GDACS disaster_notification
            ├─> KeyedCoProcessFunction : corrélation via moteur Phase 3.7
            ├─> état borné (ListState + ValueState, TTL)
            └─> Kafka Sink -> data.features (résultats de corrélation)
```

Les deux jobs consomment `data.raw` avec leur propre groupe consommateur.
Aucun nouveau topic n'est créé : le sink réutilise `data.features`, déjà
défini dans `kafka/config/topics.conf`.

## 3. Fichiers créés et modifiés

### Créés

| Chemin | Rôle |
|---|---|
| `streaming/correlation/flink_integration.py` | Helpers pure-Python (paramétrage, parsing des wrappers, classification USGS/GDACS, sérialisation, bâtisseurs d'événements de test) |
| `streaming/jobs/kafka_correlation.py` | Job Flink Phase 3.8 : source Kafka, `KeyedCoProcessFunction`, sink `data.features` |
| `tests/test_flink_correlation.py` | 30 tests unitaires purs Python (sans Docker/Kafka) |
| `docs/phase-3.8-flink-correlation-integration.md` | Ce document |

### Modifiés

Aucun fichier existant n'a été modifié. Le moteur Phase 3.7, le job Phase 3.6,
le parsing Phase 3.4 et l'event time Phase 3.5 sont préservés intacts.

## 4. Fonctionnement du traitement streaming

Le job `streaming/jobs/kafka_correlation.py` :

1. Lit `data.raw` via `KafkaSource` (groupe `agenticstream-flink-correlation`).
2. Décode et valide chaque message avec `parse_event_time_record` (Phase 3.4/3.5).
3. Séparément, filtre :
   - les événements USGS `earthquake_observed` (`is_usgs_earthquake`);
   - les événements GDACS `disaster_notification` (`is_gdacs_notification`).
4. Connecte les deux flux avec `KeyedCoProcessFunction` sur une clé unique
   (`GLOBAL_KEY`), de sorte que tous les événements soient traités par la même
   instance de tâche.
5. Pour chaque nouvel événement USGS, le compare à tous les événements GDACS
   encore présents en état (et inversement) via `correlate_pair()` du moteur
   Phase 3.7.
6. Publi les résultats non rejetés et non déjà émis dans `data.features`
   (clé Kafka = `correlation_id`, valeur = JSON du `CorrelationResult`).

Le job utilise `WatermarkStrategy.no_watermarks()` : aucun watermark n'est
assigné. Par conséquent, les timestamps de notification GDACS et les
`valid_time` futurs d'Open-Meteo ne contaminent jamais les watermarks USGS.

## 5. Rôle de chaque composant

### `KeyedCoProcessFunction` (`CorrelationCoProcessFunction`)

- `process_element1` : traite un événement USGS, l'ajoute à l'état USGS, puis
  le croise avec tous les événements GDACS en état.
- `process_element2` : traite un événement GDACS, l'ajoute à l'état GDACS, puis
  le croise avec tous les événements USGS en état.
- Les deux méthodes utilisent `correlate_pair()` (Phase 3.7) pour évaluer la
  compatibilité sémantique, géographique et temporelle.
- Les résultats déjà émis (même `correlation_id`) sont ignorés (déduplication).

### `parse_event_time_record` (Phase 3.4/3.5)

Décode le JSON Kafka, valide l'enveloppe commune et ajoute les métadonnées
d'heure normalisée UTC (`utc`, `epoch_millis`).

### Moteur Phase 3.7 (`streaming/correlation/engine.py`)

Fournit `correlate_pair(usgs_event, gdacs_event, config)` qui retourne un
`CorrelationResult` avec : `correlation_id`, `status`,
`confidence_score`, `distance_km`, `temporal_match`, `geographic_match`,
`evidence`, `rejection_reasons`. Aucune logique métier n'est dupliquée dans le
job Flink.

### Kafka Sink

Écrit dans `data.features` avec `KafkaRecordSerializationSchema` (clé et
valeur en `SimpleStringSchema`). La clé est le `correlation_id`, ce qui assure
une clé Kafka stable pour un même couple d'événements.

## 6. Stratégie de partitionnement géographique

Les deux flux USGS et GDACS sont partitionnés sur une **clé unique globale**
(`GLOBAL_KEY = "agenticstream-correlation"`). Tous les événements arrivent donc
sur la même instance de tâche (parallélisme 1).

**Avantage :** aucune corrélation n'est perdue à cause d'une frontière de
cellule géographique. Un événement USGS et un événement GDACS proches mais
situés de part et d'autre d'une limite de cellule sont toujours comparés.

**Inconvénient :** tous les événements passent par une seule instance, ce qui
limite la parallélisme. C'est un choix volontaire et documenté pour cette
première version, adapté aux faibles volumes de développement et à la
contrainte de parallélisme 1. Un partitionnement par cellule géographique avec
gestion des cellules voisines est une amélioration possible pour une phase
ultérieure, mais il doit gérer explicitement les transferts d'état entre
cellules pour éviter les pertes de corrélation.

Le partitionnement par cellule n'est **pas** une distance géographique
exacte ; il sert seulement à réduire le nombre de comparaisons. Ici, comme la
clé est unique, la comparaison reste exhaustive entre les événements en état,
ce qui garantit l'exactitude.

## 7. Gestion de l'état Flink

Trois états Flink, tous avec **TTL de nettoyage** (processing-time) :

| État | Type | Clé | Rôle | TTL |
|---|---|---|---|---|
| `usgs_events` | `ListState<String>` | `GLOBAL_KEY` | Enregistrements USGS bruts encore pertinents | `CORRELATION_STATE_TTL_HOURS` (défaut 24h) |
| `gdacs_events` | `ListState<String>` | `GLOBAL_KEY` | Enregistrements GDACS bruts encore pertinents | `CORRELATION_STATE_TTL_HOURS` (défaut 24h) |
| `emitted_correlation_ids` | `ValueState<String>` | `GLOBAL_KEY` | Liste des `correlation_id` déjà émis (déduplication) | `CORRELATION_STATE_TTL_HOURS` (défaut 24h) |

Configuration du TTL :

```python
StateTtlConfig.new_builder(Duration.of_millis(state_ttl_ms))
    .set_update_type(StateTtlConfig.UpdateType.CreateAndAccess)
    .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
    .build()
```

- **TTL basé sur le processing-time** : les événements expirant sont automatiquement
  supprimés par Flink, évitant toute accumulation indéfinie.
- **`NeverReturnExpired`** : un événement expiré n'est jamais retourné par `get()`,
  même s'il n'a pas encore été physiquement purgé.
- **`CreateAndAccess`** : le TTL est rafraîchi à la création et à chaque accès,
  de sorte qu'un événement fréquemment consulté reste en état.

L'état est **borné dans le temps** : un événement plus ancien que le TTL est
éligible au nettoyage. Aucun événement n'est conservé indéfiniment.

**Lors d'un redémarrage :** l'état Flink est restauré depuis les checkpoints
(si activés). Sans checkpoint, l'état est reconstruit à vide depuis les
événements lus à partir de l'offset Kafka configuré. Les doublons de `event_id`
produits par l'Outbox (at-least-once) sont gérés par la déduplication
`correlation_id`.

## 8. Timers et stratégie de nettoyage

Aucun timer Flink explicite n'est enregistré. Le nettoyage repose entièrement
sur le **TTL processing-time** de Flink (`StateTtlConfig`). Cela évite
l'accumulation de timers non nettoyés et simplifie le code.

Les événements expirés par TTL ne sont plus retournés par `get()`, donc ils
ne participent plus aux nouvelles corrélations. Ils restent cependant
consultables jusqu'à leur purge physique par Flink.

## 9. Règles temporelles et géographiques

Toutes les règles sont déléguées au moteur Phase 3.7 :

- **Sémantique :** seul `usgs.event_type == "earthquake_observed"` avec
  `gdacs.payload.hazard_type_code == "EQ"` (insensible à la casse) peut
  produire une corrélation positive.
- **Géographique :** distance Haversine point-à-point ou point-à-bbox,
  seuil `max_distance_km` (défaut 50 km). Les coordonnées WGS84 sont
  validées ; un degré n'est jamais traité comme une distance fixe en km.
- **Temporelle :** `usgs.event_time` (origine, UTC) comparé à l'intervalle
  GDACS `active_from` / `active_to` (UTC), avec tolérance configurable
  `temporal_tolerance_seconds` (défaut 0). La date de notification GDACS
  n'est jamais utilisée comme date d'occurrence.

Open-Meteo est ignoré ; ses `valid_time` futurs n'ont aucun impact.

## 10. Intégration avec le moteur Phase 3.7

Le job Flink importe et appelle directement :

```python
from streaming.correlation import CorrelationConfig, correlate_pair
```

`correlate_pair(usgs_event, gdacs_event, config=self.config)` est invoqué pour
chaque paire candidate. Le résultat `CorrelationResult` est sérialisé via
`serialize_correlation()` (module `flink_integration.py`) et envoyé au sink.

Aucun calcul géographique, temporel ou de confiance n'est dupliqué dans le job
Flink. Le moteur Phase 3.7 reste la référence métier unique.

## 11. Topic de sortie et schéma

**Topic :** `data.features` (existant, 3 partitions, replication factor 1).

**Clé Kafka :** `correlation_id` (chaîne, stable et déterministe).

**Valeur Kafka :** JSON compact du `CorrelationResult.to_dict()`, contenant :

| Champ | Description |
|---|---|
| `correlation_id` | Identifiant déterministe SHA-256 du couple |
| `correlation_type` | `usgs_gdacs_earthquake` |
| `usgs_event_id` | Identifiant USGS |
| `gdacs_event_id` | Identifiant GDACS |
| `correlated_at` | Timestamp UTC de corrélation |
| `status` | `confirmed`, `potential` ou `rejected` |
| `confidence_score` | Score en [0, 1] arrondi à 2 décimales |
| `confidence_level` | `high`, `medium`, `low` ou `none` |
| `temporal_match` | Booléen |
| `geographic_match` | Booléen |
| `distance_km` | Distance en km (ou null) |
| `temporal_difference_seconds` | Décalage signé vers l'intervalle (ou null) |
| `evidence` | Détail des preuves et facteurs de confiance |
| `rejection_reasons` | Motifs de rejet explicites (vide si accepté) |

Les résultats `potential` et `rejected` ne sont **pas** transformés en
corrélations confirmées.

## 12. Déduplication

- Le `correlation_id` est déterministe : même couple USGS/GDACS → même ID
  (basé sur `event_id` des deux sources, `rule_version` et `evidence`).
- Un `ValueState` `emitted_correlation_ids` conserve les IDs déjà émis.
- Avant d'émettre un résultat, le job vérifie que l'ID n'est pas déjà présent.
- Le même TTL s'applique : les IDs émis expirent après la durée de conservation,
  ce qui permet une nouvelle émission si le couple est revu après expiration du
  TTL (comportement acceptable pour une première version ; pas de claim
  d'exactly-once).

**Garantie réelle :** at-least-once au mieux. L'Outbox de Phase 2 livre
au moins une fois, donc un même `event_id` peut apparaître plusieurs fois dans
`data.raw`. La déduplication par `correlation_id` empêche les doublons de
résultats tant que l'état est présent. Aucun exactly-once n'est garanti car
les checkpoints et le sink transactionnel ne sont pas configurés dans cette
phase.

## 13. Configuration et variables d'environnement

Lues par `CorrelationJobSettings.from_environ()` :

| Variable | Défaut | Rôle |
|---|---|---|
| `CORRELATION_KAFKA_BOOTSTRAP_SERVERS` | `kafka:19092` | Broker Kafka |
| `CORRELATION_KAFKA_TOPIC` | `data.raw` | Topic source |
| `CORRELATION_KAFKA_GROUP_ID` | `agenticstream-flink-correlation` | Groupe consommateur |
| `CORRELATION_KAFKA_STARTING_OFFSETS` | `earliest` | `earliest` ou `latest` |
| `CORRELATION_KAFKA_BOUNDED` | `false` | `true` pour lire jusqu'au dernier offset au démarrage |
| `CORRELATION_OUTPUT_TOPIC` | `data.features` | Topic de sortie |
| `CORRELATION_STATE_TTL_HOURS` | `24` | Durée de conservation de l'état (heures) |

La configuration du moteur Phase 3.7 est lue séparément par
`CorrelationConfig.from_environ()` :

| Variable | Défaut | Rôle |
|---|---|---|
| `CORRELATION_MAX_DISTANCE_KM` | `50.0` | Seuil géographique km |
| `CORRELATION_TEMPORAL_TOLERANCE_SECONDS` | `0` | Tolérance temporelle secondes |
| `CORRELATION_MIN_CONFIDENCE_CONFIRMED` | `0.7` | Seuil confirmé |
| `CORRELATION_MIN_CONFIDENCE_POTENTIAL` | `0.4` | Seuil potentiel |
| `CORRELATION_EARTH_RADIUS_KM` | `6371.0` | Rayon terrestre km |

## 14. Commandes pour lancer le traitement

Le job s'exécute dans l'image Docker PyFlink `agenticstream-pyflink-runtime:2.3.1`,
sur le réseau Docker existant `agenticstream_default`.

### Construction / vérification de l'image

L'image est construite à partir de `streaming/runtime/Dockerfile` (Flink 2.3.1,
PyFlink 2.3.1, connecteur Kafka JAR). Aucune modification de l'image n'est
requise pour Phase 3.8 : le JAR Kafka est déjà présent.

### Lancement du job

```powershell
$streamingPath = (Resolve-Path .\streaming).Path
$ingestionPath = (Resolve-Path .\ingestion).Path
docker run --rm --network agenticstream_default `
  --mount "type=bind,source=$streamingPath,target=/opt/agenticstream/streaming,readonly" `
  --mount "type=bind,source=$ingestionPath,target=/opt/agenticstream/ingestion,readonly" `
  --workdir /opt/agenticstream `
  --env PYTHONPATH=/opt/agenticstream `
  --env CORRELATION_KAFKA_GROUP_ID=agenticstream-flink-correlation `
  --env CORRELATION_KAFKA_STARTING_OFFSETS=earliest `
  --env CORRELATION_KAFKA_BOUNDED=false `
  --entrypoint python agenticstream-pyflink-runtime:2.3.1 `
  -u /opt/agenticstream/streaming/jobs/kafka_correlation.py
```

`Ctrl+C` arrête l'exécution. Pour un parcours borné :
`--env CORRELATION_KAFKA_BOUNDED=true`.

## 15. Commandes pour injecter des événements de test et lire les résultats

Injecter dans `data.raw` (depuis l'hôte Windows, `127.0.0.1:9092`) :

```powershell
# Exemple : publier un événement USGS puis un événement GDACS EQ compatible
# via confluent-kafka ou un client Kafka équivalent
```

Lire les résultats depuis `data.features` :

```powershell
.\.venv\Scripts\python.exe -m kafka-console-consumer.sh `
  --bootstrap-server 127.0.0.1:9092 `
  --topic data.features `
  --from-beginning
```

Ces commandes nécessitent que le broker Kafka soit en cours d'exécution.
Elles n'ont pas été exécutées dans le cadre de cette phase (voir Section 17).

## 16. Tests disponibles et résultats réellement vérifiés

### Tests unitaires purs Python (sans Docker/Kafka)

`tests/test_flink_correlation.py` couvre :

1. Paire USGS/GDACS EQ géographiquement et temporellement compatible → `confirmed`.
2. Événements trop éloignés → rejet géographique.
3. Événements en dehors de l'intervalle GDACS → rejet temporel.
4. GDACS non-EQ (sécheresse) → rejet sémantique.
5. Événement USGS invalide → rejet sans crash.
6. GDACS sans intervalle valide → rejet temporel (aucune date d'occurrence inventée).
7. Ordre d'arrivée différent → même `correlation_id` et même résultat.
8. Paire dupliquée → même `correlation_id` (déduplication logique).
9. Événements de part et d'autre d'une frontière de cellule → corrélation conservée (clé unique globale).
10. Nettoyage de l'état : couvert par la conception TTL (conception, pas test d'expiration Flink en local).
11. Prévention des corrélations répétées → même ID, émission unique.
12. Événements tardifs : pas de watermark dans ce job ; le TTL gère la durée de conservation.
13. Sérialisation du résultat → JSON stable avec tous les champs requis.
14. Événements Open-Meteo ignorés → classés ni USGS ni GDACS.

### Résultats vérifiés localement

```
.\.venv\Scripts\python.exe -m pytest tests\test_flink_correlation.py -v
30 passed

.\.venv\Scripts\python.exe -m pytest -q
381 passed in 9.00s

.\.venv\Scripts\python.exe -m pip check
No broken requirements found

.\.venv\Scripts\python.exe -m py_compile streaming\jobs\kafka_correlation.py streaming\correlation\flink_integration.py
(succès, pas de sortie d'erreur)

git diff --check
(succès, pas de marqueurs de conflit ni d'erreurs d'espaces)
```

### Vérification de compatibilité PyFlink 2.3.1 (image Docker)

Tous les imports et signatures utilisés par le job ont été vérifiés dans
l'image `agenticstream-pyflink-runtime:2.3.1` :

- `pyflink.datastream.functions.KeyedCoProcessFunction`
- `pyflink.datastream.state.ListStateDescriptor`, `ValueStateDescriptor`, `StateTtlConfig`
- `pyflink.datastream.connectors.kafka.KafkaSink`, `KafkaRecordSerializationSchema`, `KafkaSource`, `KafkaOffsetsInitializer`
- `KeyedCoProcessFunction.process_element1(self, value, ctx)` et `process_element2(self, value, ctx)`
- `KafkaRecordSerializationSchema` avec clé et valeur séparées (`SimpleStringSchema`)

Résultat : `PYFLINK_API_OK` — toutes les API Phase 3.8 sont disponibles.

### Problème découvert et correction

**Problème :** Dans `streaming/jobs/kafka_correlation.py`, la méthode
`_try_correlate()` émettait une simple chaîne JSON :

```python
yield serialize_correlation(result)
```

alors que le flux Flink déclarait un type de sortie
`Types.TUPLE([Types.STRING(), Types.STRING()])` et que le `KafkaSink` est
configuré avec une clé et une valeur séparées
(`KafkaRecordSerializationSchema` + `SimpleStringSchema` pour chacune).
Cette incohérence aurait provoqué une erreur de sérialisation Flink à
l'exécution.

**Correction :** `_try_correlate()` émet désormais un tuple
`(correlation_id, serialized_json)` :

```python
yield (
    result.correlation_id,
    serialize_correlation(result),
)
```

- La clé Kafka est `correlation_id` (chaîne stable et déterministe).
- La valeur Kafka est le JSON complet du `CorrelationResult`.
- Le type de sortie Flink `Types.TUPLE([Types.STRING(), Types.STRING()])`
  est maintenant cohérent avec ce qui est émis.

**Ce qui n'a pas été testé :** aucun test d'intégration réel Kafka → Flink →
Kafka n'a été exécuté. Le broker Docker n'a pas été démarré pour cette phase.
Le job Flink n'a pas été lancé dans l'image PyFlink Docker. Ces validations
restent à faire (Section 17).

## 17. Limites techniques et points restant à valider

- **Aucun test d'intégration Kafka réel exécuté.** Le job n'a pas été lancé
  dans l'image Docker `agenticstream-pyflink-runtime:2.3.1` contre le broker
  Kafka. Les imports et signatures PyFlink 2.3.1 ont été vérifiés dans l'image
  (`PYFLINK_API_OK`), mais la publication effective dans `data.features`
  reste à valider.
- **Aucun checkpoint configuré.** Sans checkpoint, l'état est perdu au
  redémarrage et les offsets Kafka sont gérés par le groupe consommateur.
- **Parallélisme 1.** Tous les événements passent par une seule instance de
  tâche. Cela limite le débit mais garantit l'exactitude sans gestion
  d'état inter-cellules.
- **TTL processing-time uniquement.** Pas de nettoyage basé sur l'event time.
  Un événement très ancien mais encore dans le TTL de processing-time reste
  en état.
- **Pas d'exactly-once.** La déduplication `correlation_id` évite les doublons
  tant que l'état est présent, mais n'équivaut pas à une garantie exactly-once.
- **État en mémoire.** Les événements sont conservés dans `ListState` jusqu'à
  expiration du TTL. Pour des volumes élevés, un index par cellule géographique
  serait préférable.
- **Santé du broker Kafka.** Lors de Phase 3.6, le healthcheck Docker du broker
  a signalé `unhealthy` avec des timeouts de 10 secondes. Cet état doit être
  vérifié avant toute intégration Kafka réelle.
- **Pas de sink vers `data.cleaned` ni DLQ.** Les événements rejetés sont
  imprimés dans les logs (`CORR_REJECTED`) mais pas publiés dans un topic
  séparé.

## 18. Garanties réelles de livraison et de reprise

| Garantie | Statut |
|---|---|
| Lecture de `data.raw` | At-least-once (via groupe consommateur Kafka) |
| Déduplication `correlation_id` | Oui, tant que l'état `emitted_correlation_ids` est présent |
| État borné par TTL | Oui (processing-time TTL) |
| Exactly-once | Non (ni checkpoints, ni sink transactionnel) |
| Tolérance aux pannes | Partielle (restauration depuis checkpoint si activé, sinon état vide) |
| Pas de perte de corrélation à la frontière de cellule | Oui (clé unique globale) |

## 19. Prochaines étapes

1. Exécuter le test d'intégration réel : démarrer Kafka, lancer le job dans
   l'image PyFlink Docker, injecter un événement USGS et un événement GDACS EQ
   compatible, vérifier la production dans `data.features`.
2. Vérifier que le job Phase 3.6 continue de produire ses agrégations
   indépendamment.
3. Activer les checkpoints Flink pour la tolérance aux pannes et la reprise
   d'état.
4. Évaluer le parallélisme et, si nécessaire, remplacer la clé unique globale
   par un partitionnement géographique avec gestion des cellules voisines.
5. Calibrer les seuils `max_distance_km`, `temporal_tolerance_seconds` et les
   seuils de confiance sur des données réelles examinées.
