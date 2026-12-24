# AgenticStream

**Real-Time Big Data Intelligence with Kafka, Flink and AI Agents** — projet universitaire.

## 1. Présentation

AgenticStream est une plateforme qui collecte des événements en temps réel depuis plusieurs API, les traite, détecte des situations importantes et déclenche des agents IA pour les analyser.

**Phase 1 (ce dépôt) :** Kafka en mode KRaft (sans ZooKeeper), 7 topics, un producteur et un consommateur Python. Flink, PostgreSQL, ML, agents, API et dashboard viendront plus tard.

## 2. Prérequis

| Outil | Version |
|---|---|
| Windows 11 avec WSL 2 | — |
| Docker Desktop (moteur WSL 2), démarré | version récente avec `docker compose` |
| Python | 3.11 |
| Git | version récente |

Mémoire : le conteneur Kafka est limité à 1 Go. Sur un PC de 8 Go, vous pouvez limiter WSL 2 en créant `%UserProfile%\.wslconfig` :

```ini
[wsl2]
memory=3GB
swap=2GB
```

Puis : `wsl --shutdown`, et redémarrez Docker Desktop.

## 3. Structure

```text
ingestion/   producers/, consumers/, schemas/ (schéma commun), config.py
kafka/       config/topics.conf (liste des topics), scripts/create-topics.sh
tests/       tests automatiques
docs/        architecture, dictionnaire de données, tests, Git
streaming/ storage/ ml/ agents/ tools/ api/ dashboard/ monitoring/ scripts/   (phases futures, vides)
```

Toutes les commandes se lancent dans **PowerShell, depuis la racine du projet**.

## 4. Vérifier Docker

```powershell
docker version
docker compose version
docker run --rm hello-world
```

Attendu : `docker version` affiche les sections **Client** et **Server** ; `hello-world` affiche `Hello from Docker!`.

## 5. Environnement Python

```powershell
py -3.11 --version
py -3.11 -m venv .venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\.venv\Scripts\Activate.ps1
python --version
```

Attendu : `Python 3.11.x`, et `(.venv)` au début de l'invite. Si `py -3.11` échoue : `winget install Python.Python.3.11`.

## 6. Dépendances

```powershell
python -m pip install -r requirements.txt
pytest
```

Attendu : `Successfully installed ...` puis `31 passed`. Ces tests n'ont pas besoin de Docker.

## 7. Démarrer Kafka

```powershell
Copy-Item .env.example .env    # facultatif, une seule fois
docker compose up -d
```

Le premier lancement télécharge l'image `apache/kafka:4.3.1`. Attendu à la fin :

```text
Container agenticstream-kafka-1       Healthy
Container agenticstream-kafka-init-1  Started
```

(La présentation exacte varie selon la version de Docker.)

## 8. Vérifier la santé

```powershell
docker compose ps -a
docker compose logs kafka-init
docker stats --no-stream
```

Attendu :
- `kafka` : `Up ... (healthy)` ;
- `kafka-init` : `Exited (0)` — **c'est normal**, il ne sert qu'à créer les topics ;
- les logs de `kafka-init` se terminent par `All topics are ready.` (attendre environ une minute si nécessaire) ;
- la mémoire de `kafka` reste sous 1 Go.

Un `WARNING` sur les noms de topics contenant un point (`.`) est sans conséquence ici.

## 9. Topics

La création est automatique. Pour la relancer (sans risque, rien n'est effacé) :

```powershell
docker compose run --rm kafka-init
```

Attendu : 7 lignes `OK ...` puis `All topics are ready.`

```powershell
docker compose exec -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
docker compose exec -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic data.raw
```

Attendu : les 7 topics (plus `__consumer_offsets` après la première consommation), puis pour `data.raw` : `PartitionCount: 3`, `ReplicationFactor: 1`, `Leader: 1`.

`--if-not-exists` ne modifie pas un topic existant. Si `topics.conf` change, le script signale la différence.

## 10. Producteur

```powershell
python -m ingestion.producers.sample_producer
```

Attendu :

```text
... INFO Delivered event_id=<uuid> to data.raw partition=<0-2> offset=<n>
```

Options : `--count 5` (plusieurs événements), `--malformed` (ajoute un message invalide).

## Connecteur USGS (sans Kafka)

Récupération unique et affichage des événements normalisés en lignes JSON :

```powershell
python -m ingestion.connectors.usgs --once
```

Polling continu (arrêt propre avec `Ctrl+C`) :

```powershell
python -m ingestion.connectors.usgs
```

Configuration facultative :

```powershell
$env:USGS_FEED_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"
$env:USGS_POLL_INTERVAL_SECONDS = "60"
```

Le connecteur utilise un cache en mémoire limité à la fenêtre glissante du flux pour éviter de retourner plusieurs fois la même version pendant un même processus. Il ne publie pas dans Kafka et ne remplace pas la déduplication durable prévue avec l’Outbox.

## Connecteur Open-Meteo (sans Kafka)

Le connecteur récupère des prévisions horaires issues de modèles, pas des observations directes de stations. Les lieux doivent être fournis via `OPEN_METEO_LOCATIONS` ; les commandes PowerShell, le format JSON et les limites sont décrits dans [la documentation du connecteur Open-Meteo](docs/phase-2-open-meteo-connector.md).

Attribution des données : [Weather data by Open-Meteo.com](https://open-meteo.com/), sous licence [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

## 11. Consommateur

```powershell
python -m ingestion.consumers.raw_consumer
```

Attendu :

```text
... INFO Listening on data.raw (127.0.0.1:9092). Press Ctrl+C to stop.
... INFO partition=<p> offset=<n> {"event_id": "...", "source": "github", ...}
```

Le groupe `raw-test-consumer` mémorise sa position. Pour tout relire : `--group relecture-1` (un nouveau nom à chaque fois).

## 12. Arrêter

```powershell
docker compose stop      # arrêt, conteneurs conservés
docker compose down      # supprime les conteneurs, GARDE les données
docker compose down -v   # ATTENTION : supprime aussi les données
```

## 13. Dépannage

Premier réflexe :

```powershell
docker compose ps -a
docker compose logs --tail 80 kafka
docker compose logs kafka-init
```

| Symptôme | Cause probable | Solution |
|---|---|---|
| `error during connect` / `dockerDesktopLinuxEngine` | Docker Desktop arrêté | Le démarrer et attendre « Engine running » |
| `port is already allocated` | Port 9092 occupé | `Get-NetTCPConnection -LocalPort 9092` ; changer `KAFKA_HOST_PORT` dans `.env`, puis `$env:KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:<port>"` |
| `Broker transport failure` / `Connection refused` | Kafka pas prêt ou arrêté | `docker compose ps` ; attendre `healthy` |
| `kafka` `unhealthy` ou code `137` | Mémoire insuffisante | Fermer des applications, vérifier `.wslconfig`, `docker compose restart kafka` |
| `$'\r': command not found` | Script en CRLF | Convertir en LF (VS Code, en bas à droite), puis `docker compose run --rm kafka-init` |
| `Invalid cluster.id` | Volume créé avec un autre `CLUSTER_ID` | `docker compose down -v` (efface les données) |
| `Topic data.raw does not exist` | `kafka-init` a échoué | Lire ses logs, puis `docker compose run --rm kafka-init` |
| `ModuleNotFoundError: ingestion` | Mauvais dossier | Se placer à la racine du projet |
| `No module named confluent_kafka` | venv inactif | `.\.venv\Scripts\Activate.ps1` |
| `running scripts is disabled` | Politique PowerShell | Commande `Set-ExecutionPolicy` de la section 5 |

## Configuration importante

| Paramètre | Rôle |
|---|---|
| `KAFKA_PROCESS_ROLES=broker,controller` | Un seul nœud KRaft |
| `CLUSTER_ID` | Identifiant fixe du cluster (ce n'est pas un secret) |
| `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093` | Quorum composé du seul nœud 1 |
| Listener `PLAINTEXT_HOST` → `127.0.0.1:9092` | Applications Python sous Windows |
| Listener `PLAINTEXT` → `kafka:19092` | Futurs services Docker |
| Listener `CONTROLLER` (9093) | Interne à KRaft, non publié |
| `KAFKA_LOG_DIRS` + volume `kafka-data` | Persistance |
| Facteurs de réplication internes = 1 | Obligatoire avec un seul broker |
| `AUTO_CREATE_TOPICS=false` | Une faute de frappe ne crée pas de topic |
| `HEAP_OPTS` 256–512 Mo, `mem_limit: 1g` | Maîtrise de la mémoire |
| Rétention 72 h / 100 Mo par partition | Maîtrise du disque |
| `enable.idempotence` + `acks=all` | Pas de doublons dus aux réessais du producteur |

Sécurité : la connexion est en clair (PLAINTEXT) et le port n'est publié que sur `127.0.0.1`. À ne pas exposer sur un réseau.

L'idempotence ne supprime pas les doublons applicatifs (par exemple, deux appels à `publish` pour le même événement).

### Client HTTP partagé (ingestion)

Le client HTTP commun utilise les paramètres suivants par défaut :

| Variable d'environnement | Défaut | Description |
|---|---:|---|
| `HTTP_CONNECT_TIMEOUT_SECONDS` | `5` | Timeout de connexion |
| `HTTP_READ_TIMEOUT_SECONDS` | `20` | Timeout de lecture |
| `HTTP_MAX_ATTEMPTS` | `5` | Nombre total de tentatives, tentative initiale incluse |
| `HTTP_BACKOFF_BASE_SECONDS` | `1` | Base du backoff exponentiel avec jitter |
| `HTTP_BACKOFF_MAX_SECONDS` | `30` | Plafond du backoff calculé |

Le client réessaie les erreurs réseau temporaires, les réponses HTTP 5xx et les 429. Pour un 429, il respecte `Retry-After` si l'en-tête est fourni ; sinon il utilise le backoff. Les autres réponses HTTP 4xx ne sont pas réessayées.

Python ne charge pas automatiquement `.env`. Dans PowerShell, les variables peuvent être définies dans la session qui lance le programme, par exemple :

```powershell
$env:HTTP_MAX_ATTEMPTS = "4"
```

## Documentation

- [Architecture](docs/architecture.md)
- [Dictionnaire de données](docs/data_dictionary.md)
- [Test de bout en bout et validation](docs/testing.md)
- [Collaboration Git](docs/git_workflow.md)
