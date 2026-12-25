# Phase 3 — Flink design and implementation preparation

## Status and scope

This is a design based on the current connector, schema, producer, Outbox and
Kafka configuration. No Flink job, dependency, Docker service, topic or schema
change is implemented by this document. The existing Python ingestion remains
the producer of normalized events; Flink is a proposed downstream consumer.

The repository has useful architecture documents that describe future
behavior. This document distinguishes those proposals from behavior verified
in the current code.

## 1. Verified current architecture

The current path is:

```mermaid
flowchart LR
    U[USGS connector]
    O[Open-Meteo connector]
    G[GDACS connector]
    U --> I[Unified Python ingestion]
    O --> I
    G --> I
    I --> Q[(SQLite Outbox)]
    Q --> P[KafkaEventPublisher]
    P --> R[(Kafka KRaft: data.raw)]
    R -. future consumer .-> F[Proposed Flink job]
    F -.-> C[(data.cleaned)]
    F -.-> X[(data.features)]
```

- Docker Compose runs one KRaft broker using `apache/kafka:4.3.1`, with a
  persistent `kafka-data` volume, a 1 GiB container limit and a configured
  512 MiB Kafka heap. There is no Flink service.
- `kafka/config/topics.conf` defines seven existing topics. Each has three
  partitions and replication factor one. Only `data.raw` is currently used by
  ingestion; the existing schema document describes `data.cleaned` and
  `data.features` as future validated/normalized events and features.
- The unified application calls each connector's `fetch_once()`, puts
  validated versions in SQLite, and dispatches pending rows to `data.raw`.
  The Outbox and producer are at-least-once across process failures: an
  acknowledged message can be resent if the process fails before SQLite marks
  it published. Consumers must therefore tolerate repeated `event_id` values.
- The producer validates/serializes with the shared schema code and uses a
  stable event key. It enables Kafka producer idempotence and `acks=all`.
- The current Python `produce()` call does **not** explicitly set a Kafka
  record timestamp. The Phase 2 specification proposes setting one, but that
  proposal is not yet reflected in the inspected producer code. Do not assume
  the Kafka timestamp equals `retrieved_at`; verify the observed broker record
  timestamp before relying on it.
- The current Python consumer uses group `raw-test-consumer` by default. A
  Flink job must use its own stable group ID.

## 2. Current event contract and source records

The common schema is enforced in
[`ingestion/schemas/event.py`](../ingestion/schemas/event.py). Its only allowed
top-level fields are the required `event_id`, `source`, `event_type`,
`event_time`, `payload`, and optional `repository`. The validator checks
non-empty strings, timezone-aware ISO 8601 `event_time`, and object-valued
`payload`; it does not validate source-specific payload fields, enumerations,
units or coordinate ranges. Unknown top-level fields are rejected.

The connectors return ordinary dictionaries validated against that contract.
Kafka metadata such as partition, offset and record timestamp is not embedded
in the JSON event.

### USGS

One USGS GeoJSON feature becomes one event:

```json
{
  "event_id": "usgs:<native_id>:<sha256>",
  "source": "usgs",
  "event_type": "earthquake_observed",
  "event_time": "<UTC ISO 8601 origin time>",
  "payload": {
    "logical_event_id": "usgs:<native_id>",
    "native_id": "<USGS feature id>",
    "longitude": -6.0,
    "latitude": 34.0,
    "depth_km": 10.0,
    "magnitude": 4.2,
    "magnitude_type": "ml",
    "place": "<source place text>",
    "source_url": "<source URL>",
    "source_updated_at": "<UTC ISO 8601, if valid>",
    "retrieved_at": "<UTC ISO 8601>",
    "version_fingerprint": "<sha256>"
  }
}
```

The values above illustrate field names and types, not a live observation.
`depth_km`, magnitude, magnitude type, place, URL and source update time are
optional. The connector requires a native ID, finite epoch-millisecond origin
time, and valid GeoJSON point; GeoJSON point coordinates are
`[longitude, latitude, optional depth]`. It converts origin/update times to UTC
with millisecond precision and `Z`. `event_time` is the earthquake origin,
not the catalog update time.

### Open-Meteo

The connector produces one event for each configured location and usable
hourly validity time:

```json
{
  "event_id": "open_meteo:<location_id>:<valid_time>:<sha256>",
  "source": "open_meteo",
  "event_type": "weather_forecast",
  "event_time": "<valid_time, UTC ISO 8601>",
  "payload": {
    "data_kind": "model_forecast",
    "location_id": "<configured id>",
    "latitude": 34.02,
    "longitude": -6.84,
    "valid_time": "<UTC ISO 8601>",
    "retrieved_at": "<UTC ISO 8601>",
    "logical_event_id": "open_meteo:<location_id>:<valid_time>",
    "version_fingerprint": "<sha256>",
    "values": {
      "temperature_2m": 20.0,
      "relative_humidity_2m": 55,
      "precipitation": 0.0,
      "wind_speed_10m": 10.0,
      "weather_code": 1
    },
    "units": {
      "temperature_2m": "<API unit>",
      "relative_humidity_2m": "<API unit>",
      "precipitation": "<API unit>",
      "wind_speed_10m": "<API unit>",
      "weather_code": "<API unit>"
    },
    "location_name": "<optional configured name>"
  }
}
```

This is a field-shape example, not a forecast. The connector's configured
hourly variables are `temperature_2m`, `relative_humidity_2m`,
`precipitation`, `wind_speed_10m` and `weather_code`. Null or invalid
individual values are omitted; an hour without any usable values is skipped.
`values` and `units` contain only the fields that remain. `location_name` is
optional. Both `event_time` and `payload.valid_time` are the forecast's valid
time, not its issue/run time. The connector explicitly does not claim a model
issuance time or observation time. Coordinates identify the configured
forecast point.

### GDACS

One RSS item becomes a `gdacs` / `disaster_notification` event. The required
source identity values are `hazard_type_code`, `gdacs_event_id` and
`gdacs_episode_id`. The connector requires a valid `gdacs:datemodified` or
item `pubDate` to produce `event_time`; it uses the former first and the
latter as fallback. Both are notification metadata, not necessarily hazard
onset.

The payload can include:

- Identity and versioning: `logical_event_id`, `hazard_type_code`,
  `gdacs_event_id`, `gdacs_episode_id`, `version_fingerprint`.
- RSS/provenance: `title`, `description`, `source_url`, `source_guid`,
  `guid_is_permalink`, `event_name`, `cap_url`, `icon_url`, `glide_id`,
  `gdacs_version`, `dc_subject`, `source_resources`.
- Alert/impact: `alert_level`, `alert_score`, `episode_alert_level`,
  `episode_alert_score`, `severity`, `population_impact`, `vulnerability`,
  `country_text`, `iso3`, `is_current`, `is_temporary` and raw boolean values
  when the source value is unrecognized.
- Time: `published_at`, `source_updated_at`, `source_added_at`, `active_from`,
  `active_to`, `retrieved_at`.
- Geometry: `latitude`, `longitude`, `bbox`, source point/GeoRSS values, and
  `source_bbox` when the input bbox is invalid.

Optional source fields are omitted when absent or invalid. Alert scores and
impact values are retained as source strings/objects; the connector makes no
universal scale or unit interpretation. A normalized point is omitted when
the WGS84 point and GeoRSS point conflict. A point uses latitude/longitude
fields; GeoRSS text is parsed in latitude-then-longitude order; the GDACS bbox
list uses `[lonmin, lonmax, latmin, latmax]`. Geometry may be unavailable or
approximate and must not be treated as a precise epicenter.

### Identity, duplicates and timestamps

- USGS logical identity is `usgs:<native_id>`.
- Open-Meteo logical identity is
  `open_meteo:<location_id>:<valid_time>`.
- GDACS logical identity is
  `gdacs:<hazard_type_code>:<gdacs_event_id>:<gdacs_episode_id>`.
- Each connector derives a SHA-256 version fingerprint from normalized
  content. `retrieved_at` is excluded; it is volatile polling metadata.
  `event_id` identifies that source version.
- Connector in-memory caches suppress repeats within an instance, and SQLite
  adds durable identity constraints. Neither the Outbox nor Kafka guarantees
  Flink will see each `event_id` exactly once.
- All normalized source dates are UTC with an explicit timezone. Open-Meteo's
  valid time can be in the future; GDACS's event time is update/publication
  time. These fields are not interchangeable measures of hazard occurrence.

## 3. Proposed processing architecture

```mermaid
flowchart LR
    K[(Kafka data.raw)]
    S[KafkaSource<br/>stable unique group]
    J[Decode UTF-8 JSON]
    V[Common + source-specific<br/>quality validation]
    R{Route by source and type}
    U[USGS occurrence stream<br/>UTC event_time + watermarks]
    G[GDACS notification +<br/>active interval state]
    M[Open-Meteo forecast state<br/>valid_time remains data]
    C[Spatial / temporal<br/>candidate correlation]
    CL[KafkaSink data.cleaned]
    FE[KafkaSink data.features]
    K --> S --> J --> V --> R
    R --> U
    R --> G
    R --> M
    U --> C
    G --> C
    M --> C
    V --> CL
    C --> FE
```

Use one Kafka source for `data.raw` and route parsed events after validation.
This avoids running three consumers with duplicated offsets and lets the job
apply source-specific timestamp rules. A malformed UTF-8/JSON message or event
that fails the existing common schema should be counted and logged, then
excluded from normal outputs. Source-specific validation should additionally
check recognized `source`/`event_type` pairs and only the payload fields
required for an operation (finite coordinates, parseable timestamps, numeric
weather values and matching units). Missing optional data must not invalidate
an otherwise valid event. There is no existing dead-letter topic; do not
silently repurpose a topic or add one in this phase.

The common Python validator can be reused in a PyFlink Python operator if the
project schema module is included in the job's Python dependencies. Keep
source-specific validation separate from `validate_event()`, whose current
contract intentionally only enforces the common envelope. Retain the original
event unchanged in `data.cleaned`; put all derived fields inside `payload`.

`data.features` can carry derived records using the same existing envelope:
non-empty deterministic `event_id`, a documented Flink feature `source`,
an agreed `event_type`, timezone-aware `event_time`, and a `payload` holding
feature values, source event IDs, match method, spatial distance/overlap,
valid-time/active-interval evidence and quality flags. These source/type
values are not currently defined by the schema or topic configuration and
must be agreed before implementation. Do not add top-level fields.

`events.detected`, `agents.requests`, `agents.results` and `decisions` remain
untouched until their downstream contracts and thresholds are separately
specified. A feature/correlation candidate is not yet a confirmed anomaly or
public warning.

## 4. Event time, watermarks and late records

### Timestamp assignment

The Kafka connector's documented default timestamp is the Kafka
`ConsumerRecord` timestamp. The current producer does not set it explicitly.
The approved Phase 2 ingestion specification says to set an explicit
publication timestamp, but the implementation has not yet done so. Before
using Kafka record time, verify its behavior with the actual librdkafka/Kafka
pair (for example, inspect record timestamp metadata); alternatively complete
the already-proposed publisher change in a separately approved phase.

For occurrence-time processing, parse `event_time` as an offset-aware ISO 8601
timestamp, normalize it to epoch milliseconds in UTC, and assign it only
after decoding and routing. Do not parse timezone-naive values or substitute
processing time for a missing required timestamp.

The Flink 2.3 Kafka connector documentation notes that setting a custom
watermark strategy directly on `KafkaSource` is not supported in PyFlink.
Python DataStream documentation does show assigning timestamps/watermarks
after an operator. The proposed PyFlink flow should therefore use a Kafka
source with no watermarks, parse and classify records, then assign a
source-specific strategy downstream. Verify this API against the pinned
PyFlink release in a small compile/run test before implementing windows.

### Separate temporal semantics

1. **USGS observed earthquakes:** use `event_time` (origin time) for the
   observed-event watermark and event-time aggregates. A bounded out-of-order
   allowance such as five minutes is an initial test value only; calibrate
   from observed feed revisions and delays. Use an idleness timeout suitable
   for the one-minute USGS poll cadence so an idle partition does not stall
   downstream watermarks.
2. **GDACS notifications:** `event_time` is `datemodified` or `pubDate`.
   It can support notification/update latency metrics in its own branch, but
   it is not an earthquake onset time. Do not join it to USGS origin time
   using an occurrence-time tolerance. Use `active_from`/`active_to` as
   explicit interval fields for alert-active lookups when both are valid.
3. **Open-Meteo forecasts:** never feed `event_time`/`valid_time` into the
   observed-event watermark. A future forecast timestamp would advance that
   watermark and make observed events appear late. Keep forecasts in bounded
   keyed state, use `valid_time` only as a comparison field, and use
   processing-time timers for cleanup and scheduled lookups as proposed in
   `phase-2-ingestion-specification.md`. Since Kafka timestamp configuration
   is not explicit in the current producer, confirm it before using it as a
   forecast arrival timestamp; `retrieved_at` is available as source polling
   metadata but is not a model issue time.

Late USGS records should be measured and counted. Initially send them to a
logged/metric side output or a test-only collector rather than dropping them
silently. There is no configured quarantine topic. Configure allowed lateness
and state retention only after measuring event delay and retention needs.

## 5. Stateful windows and genuine spatial-temporal correlation

### Initial bounded computations

- Build an event-time USGS count/summary window keyed by a coarse geographic
  cell. A five-minute tumbling window is a reasonable test candidate, not a
  calibrated detection threshold.
- Keep GDACS notifications and active intervals in keyed state by a
  conservative spatial index. Expire entries using processing-time timers and
  a bounded retention policy; never retain all RSS history indefinitely.
- Keep Open-Meteo records by configured location/spatial cell and
  `valid_time`, bounded by a configurable forecast horizon (the existing Phase
  2 design suggests testing 48 hours). On a new alert, look up stored forecast
  slots; on a new forecast, look up active alerts. `valid_time` remains the
  interval predicate, not the timer or watermark clock.
- Use a coarse grid/geohash only to find candidates, including neighboring
  cells at boundaries. Then confirm with a geodesic distance or point-in-bbox
  calculation. Respect WGS84 axis order and the connector's GDACS bbox order;
  handle anti-meridian bboxes. Country text or a broad region alone is not a
  precise spatial match.

### Three-source candidate rule

A defensible initial three-source **co-location candidate** can be formed
when all of these data actually exist:

1. A GDACS item has valid `active_from`, `active_to`, and usable point or
   bbox geometry.
2. A USGS earthquake point falls inside/near that GDACS geometry and its
   origin `event_time` falls within the GDACS active interval.
3. An Open-Meteo configured location is in the same confirmed area and has a
   forecast slot whose `valid_time` falls in the active interval and within a
   bounded, configured context horizon relative to the USGS origin.

The initial 50 km candidate radius from the Phase 2 specification may be
tested for point-to-point candidates, but a point-to-bbox intersection should
be handled as geometry intersection rather than pretending the bbox is a
point. Calibrate thresholds on reviewed data. If required geometry or
interval endpoints are absent or invalid, preserve the raw normalized event
but do not claim a three-way spatial-temporal match. A country-only association
may be shown as regional context in a separate, lower-confidence feature; it
must not satisfy this precise-match rule.

This is a co-occurrence/context rule, **not causal attribution or independent
confirmation**. Open-Meteo data are forecasts, not independent weather
observations; GDACS may share source inputs with other providers; GDACS active
dates may be broader than hazard onset. The present connector does not expose
a distinct, verified hazard-onset field. Therefore the 30-minute earthquake
candidate tolerance from the earlier specification must not be applied to
GDACS publication/update time. If a future source field supplies a reliable
occurrence time, evaluate a separate bounded event-time join against USGS.
Do not assume that all GDACS hazard codes have a meaningful mapping to every
weather variable; validate any hazard-to-variable matrix against source
documentation before adding interpretation or thresholds.

For each emitted candidate, include the contributing `event_id` values,
interval and spatial predicates, distance/overlap method, missing-data flags
and the rule version inside the derived payload. That makes the output
auditable and avoids turning an association into an unsupported claim.

## 6. Kafka/Flink compatibility and runtime

### Version recommendation

At research time, Apache's downloads page lists Flink **2.4.0** as the latest
stable Flink release, but its Kafka connector documentation says a Kafka
connector is not yet available for that release. Maven Central metadata lists
`flink-connector-kafka` through **5.1.0-2.3**, not a 2.4 connector.

For a first implementation, pin this supported artifact pairing rather than
selecting the latest Flink core without a connector:

| Component | Proposed version | Evidence / constraint |
|---|---:|---|
| Flink runtime | `2.3.1` | Official release and Docker documentation; image tag shown as `flink:2.3.1-scala_2.12`. |
| PyFlink | `apache-flink==2.3.1` | PyPI release supports Python 3.9–3.12, including Python 3.11. Deploy in Linux containers, not by adding it to the existing host venv. |
| Kafka connector | `flink-connector-kafka:5.1.0-2.3` | Flink 2.3 connector documentation. For PyFlink, that documentation provides the shaded `flink-sql-connector-kafka-5.1.0-2.3.jar` dependency. |
| Existing broker | `apache/kafka:4.3.1` | Current Compose setting; no change proposed. |
| Java | Java 17 | Flink 2.x documentation recommends Java 17 and uses it by default in the official Docker image. |

The Flink Kafka connector documentation says modern Kafka clients are
backward-compatible with broker versions 2.1.0 and later. This supports
protocol-level plausibility with the project's Kafka 4.3.1 broker; it is not
a verified end-to-end Flink 2.3.1 / connector 5.1.0-2.3 / Kafka 4.3.1
compatibility test or a vendor compatibility matrix. Make an integration
smoke test against the exact Compose broker a release gate.

The PyPI `apache-flink` package brings a substantial dependency set (including
Apache Beam, pandas and PyArrow). Keep it out of the existing lightweight
Python 3.11 ingestion environment. Build a separate Linux-based job/runtime
image from the pinned Flink image, ensure a compatible Python 3.11 interpreter
and PyFlink libraries are available to JobManager/TaskManager Python workers,
and include the connector JAR as documented. Verify that the selected image
contains the required Python runtime rather than assuming the Flink base
image alone is sufficient.

### Source, offsets and delivery

- Subscribe only to `data.raw` with a new stable group such as
  `agenticstream-flink-phase3`; do not reuse `raw-test-consumer`.
- For the first deployment, define whether an empty group starts at earliest
  (recommended for retained development data) or latest (only for a clean
  demonstration). Thereafter source offsets in completed Flink checkpoints
  are authoritative on restore. The Kafka source commits offsets on completed
  checkpoints for monitoring; the connector documentation clarifies that
  Kafka committed offsets alone are not the source's fault-tolerance state.
- Enable checkpointing before enabling transactional Kafka sinks. Start with
  one concurrent checkpoint and a moderate interval (for example 30–60
  seconds for a low-volume local job); tune timeout and interval from measured
  job duration. Store checkpoints on a dedicated persistent Docker volume,
  not only in JobManager memory or a container filesystem. Retain externalized
  checkpoints for intentional local restarts and document cleanup separately.
- For `data.cleaned` and `data.features`, use the Kafka sink's
  `EXACTLY_ONCE` delivery mode only together with successful checkpoints,
  durable checkpoint storage, a stable unique transactional ID prefix, and
  Kafka transaction timeout settings compatible with checkpoint/recovery
  duration. Downstream consumers requiring committed-only output must use
  `read_committed`.
- The single broker has transaction-state replication factor and minimum ISR
  set to one. This enables local transactional tests but gives no broker
  high availability. Flink/Kafka transactional sink guarantees do not erase
  duplicate source records from the at-least-once Outbox. Deduplicate or make
  downstream processing idempotent using `event_id` and deterministic feature
  IDs.
- Use a bounded fixed-delay restart strategy with a finite retry policy. A
  permanently invalid record should not trigger an unbounded restart loop;
  validation rejects should be observable via counters/logging.

## 7. Resource and deployment considerations

The README suggests a 3 GiB WSL memory limit for an 8 GiB Windows computer;
Kafka alone has a 1 GiB Compose limit. A Flink JobManager, TaskManager, JVM,
Python worker, checkpoints and Docker/WSL overhead add substantial memory
pressure. No resource measurement for Flink exists in this repository, so
there is no verified safe memory limit to claim.

Keep the first deployment deliberately small:

- Add Flink only behind an opt-in Compose profile in a later approved change.
- Start one JobManager and one TaskManager, one task slot, and job parallelism
  one. Although `data.raw` has three partitions, processing all partitions
  sequentially is preferable to exhausting an 8 GiB development machine.
- Apply and measure container memory limits with `docker stats`; verify WSL
  memory and Python worker overhead before running the full stack. Do not
  increase WSL memory or change the current Compose file as part of this
  design task.
- Keep checkpoint data in its own named volume. Do not remove the existing
  `kafka-data` volume or any future checkpoint volume as routine troubleshooting.
- Avoid extra services such as a schema registry, ZooKeeper, Spark or Hadoop.
  Kafka remains KRaft and Flink uses the existing broker.

## 8. Proposed files and dependencies for a later implementation

These are candidates, not changes made now:

| Path | Purpose |
|---|---|
| `streaming/flink_job.py` (or a small `streaming/` package) | PyFlink source, decode/validation, routing, stateful correlation and sinks. |
| `streaming/requirements-flink.txt` or a dedicated image build file | Pin `apache-flink==2.3.1` separately from ingestion dependencies. |
| Docker Compose | Add opt-in JobManager/TaskManager services, network access to `kafka:19092`, resource limits and a persistent checkpoint volume. |
| `tests/streaming/` | Offline parsing, validation, timestamp, state/geometry, late-event and correlation tests; then a Kafka integration smoke test. |
| `docs/phase-3-flink-design.md` | This design; implementation documentation should be a separate update after code exists. |

The Kafka connector JAR is a runtime artifact, not a Python `requirements.txt`
dependency. Pin it separately and make it available to the PyFlink job using
the dependency mechanism documented for the selected release.

## 9. Test and verification strategy

1. **Pure Python unit tests:** envelope validation, source-specific payload
   validation, UTC timestamp parsing, missing fields, invalid coordinates,
   GeoJSON/GDACS coordinate order, bbox edge cases, and deterministic feature
   identities. Use the existing connector fixtures; do not call public APIs.
2. **Timestamp/watermark tests:** USGS origin timestamps are assigned in UTC;
   GDACS notification time is not mistaken for onset; a future Open-Meteo
   `valid_time` never advances the observed-event watermark; idleness and late
   USGS records are observable.
3. **State/correlation tests:** exact distance and bbox predicates, neighboring
   spatial cells, active-interval edges, absent geometry/dates, forecast
   horizon and TTL cleanup; assert the three-source rule cannot emit when any
   required evidence is missing.
4. **Local Flink execution:** run a bounded fixture stream through the
   operators at parallelism one and assert the exact `data.cleaned` envelope
   and derived `data.features` envelope. Verify checkpoints restore state and
   offsets with the chosen PyFlink version.
5. **Compose integration smoke test:** against the existing Kafka 4.3.1
   broker, publish a known valid and malformed record to `data.raw`, verify
   valid output on existing destination topics, inspect transactional visibility
   with `read_committed`, stop/restart the job from a checkpoint, and confirm
   no lost committed output. This test is required before claiming connector
   interoperability or sink guarantees.
6. **Resource check:** measure idle/startup/steady-state memory, checkpoint
   size and throughput with `docker stats` under the current WSL limit.
   Keep existing Phase 2 tests passing; Flink's heavy dependencies and tests
   should run separately from the existing ingestion environment.

## 10. Risks, unresolved questions and roadmap

### Known risks and unresolved information

- The Flink 2.4 Kafka connector has not yet been published in the official
  release documentation/Maven metadata checked for this design. Recheck the
  release matrix when implementation starts.
- Exact interoperability of the recommended Flink/connector pair with Kafka
  4.3.1 is not tested in this repository.
- Kafka producer timestamps are implicit today, despite the Phase 2 design
  expecting an explicit timestamp. Inspect actual records or make the separate
  approved producer change before depending on record time.
- GDACS exposes notification time and active bounds in the current normalized
  payload, but no distinct reliable hazard-onset timestamp. `active_from` is
  not proof of an exact earthquake origin time.
- Open-Meteo contains forecast valid time and retrieval time, but no model
  issue time. A retrospective match on `valid_time` does not establish that a
  forecast was available before an event.
- Point/bbox accuracy varies, coordinates can be absent, and bbox geometry
  can be broad. Avoid false precision and calibrate distances against
  reviewed examples.
- There is no dead-letter topic, established derived-event convention, or
  confirmed Flink memory budget. Agree these before job implementation.
- Three partitions and replication factor one limit parallelism and provide no
  broker redundancy. Local exactly-once sink transactions are not equivalent
  to production high availability.

### Ordered implementation roadmap

1. Recheck Flink release and connector artifact versions; compile a minimal
   PyFlink 2.3.1 DataStream job with the exact Kafka JAR and Python 3.11
   container image.
2. Resolve the implicit Kafka timestamp discrepancy and agree feature
   envelope conventions (`source`, `event_type`, deterministic IDs).
3. Implement decode, common-schema reuse, source-specific quality validation,
   source routing and observable rejects; test without Kafka.
4. Implement separate observed/notification time paths and bounded
   Open-Meteo keyed state; verify timestamps and watermarks before joins.
5. Add bounded windows and spatial/active-interval candidate matching with
   explicit evidence; calibrate thresholds before producing detected events.
6. Add existing-topic sinks, durable checkpoints, restart policy and Kafka
   transactions; verify the exact Compose broker with an end-to-end restart
   test.
7. Add an opt-in Compose profile and measured memory limits, then document
   deployment, monitoring, recovery and checkpoint-volume handling.

No Flink implementation or runtime validation has been performed as part of
this design step. The existing Phase 2 test results remain those recorded in
the Phase 2 documentation; they are not Flink test results.

## References

### Repository

- [Common event schema](../ingestion/schemas/event.py)
- [USGS connector](../ingestion/connectors/usgs.py)
- [Open-Meteo connector](../ingestion/connectors/open_meteo.py)
- [GDACS connector](../ingestion/connectors/gdacs.py)
- [Unified ingestion](../ingestion/producers/unified_ingestion.py)
- [Kafka publisher](../ingestion/producers/sample_producer.py)
- [SQLite Outbox store](../ingestion/outbox/store.py)
- [SQLite Outbox dispatcher](../ingestion/outbox/dispatcher.py)
- [Topic configuration](../kafka/config/topics.conf)
- [Docker Compose](../docker-compose.yml)
- [Data dictionary](data_dictionary.md)
- [Phase 2 ingestion specification](phase-2-ingestion-specification.md)
- [Requirements](../requirements.txt)

### Official Flink and Kafka documentation

- [Apache Flink downloads and releases](https://flink.apache.org/downloads/)
- [Flink 2.3 Kafka connector](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/)
- [Flink 2.3 event time and watermarks](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/event-time/generating_watermarks/)
- [Flink 2.3 checkpointing](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/checkpointing/)
- [Flink 2.3 Java compatibility](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/java_compatibility/)
- [Flink 2.3 Docker deployment](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/)
- [PyFlink 2.3.1 on PyPI](https://pypi.org/project/apache-flink/2.3.1/)
- [Kafka connector artifacts on Maven Central](https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/)
- [Kafka protocol compatibility](https://kafka.apache.org/protocol.html#protocol_compatibility)
