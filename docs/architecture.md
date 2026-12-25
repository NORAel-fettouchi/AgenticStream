# Architecture

## Phase 1 (implémentée)

```mermaid
flowchart LR
    P[Producteur Python<br/>Windows] -->|127.0.0.1:9092| R[(data.raw)]
    R --> C[Consommateur Python<br/>Windows]
    I[kafka-init<br/>s'exécute une fois] -->|kafka:19092| K[Kafka KRaft<br/>broker + controller]
    K --- V[(volume kafka-data)]
```

`data.raw` est un topic du broker Kafka. Les 6 autres topics sont créés mais pas encore utilisés.

## Cible (prévue, non implémentée)

```mermaid
flowchart LR
    API[API réelles<br/>au moins 3 sources] --> RAW[(data.raw)]
    RAW --> F[Apache Flink]
    F --> CL[(data.cleaned)]
    F --> FE[(data.features)]
    F --> EV[(events.detected)]
    RAW --> PQ[Parquet<br/>historique]
    CL --> PQ
    FE --> PG[(PostgreSQL)]
    EV --> O[Agent Observer]
    O --> RQ[(agents.requests)]
    RQ --> AG[Investigator, Analytics,<br/>Critic, Decision]
    AG <--> T[Outils + modèle ML]
    T <--> PQ
    T <--> PG
    AG --> RS[(agents.results)]
    AG --> D[(decisions)]
    D --> A[Action / alerte<br/>API et dashboard]
    D --> PG
```

| Composant futur | Connexion |
|---|---|
| Flink | Dans Docker, `kafka:19092` ; fenêtres en temps événement basées sur `event_time` |
| Parquet | Historique des événements bruts et traités (rejeu, investigation) |
| PostgreSQL | Agrégats récents et historique persistant des investigations |
| Agents IA | Communiquent par `agents.requests` / `agents.results`, interrogent les données via des outils |
| Monitoring | Métriques Kafka, Flink et agents |

## Exigences du cahier des charges reportées

Limitation de débit et réessais vers les API (ingestion), traitement des événements tardifs (Flink), tests de pannes, évaluation et monitoring.

## Contrainte mémoire (8 Go)

Tous les services ne tiendront peut-être pas en même temps. Prévoir des profils Docker Compose et des limites mémoire à chaque phase, puis mesurer avec `docker stats`.
