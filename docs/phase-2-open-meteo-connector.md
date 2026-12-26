# Connecteur Open-Meteo — Phase 2

## 1. Objectif et périmètre

Le connecteur Open-Meteo ajoute des prévisions météorologiques horaires aux
événements d’AgenticStream. Il peut interroger plusieurs lieux configurés dans
un même processus et produit un événement par lieu et par heure de validité.
Ces événements pourront ensuite servir de contexte temporel et géographique
aux investigations multi-sources prévues par le projet.

Open-Meteo fournit des prévisions issues de modèles météorologiques. Ces
valeurs **ne sont pas nécessairement des observations directes de stations
météorologiques**. Le connecteur marque explicitement les événements
`data_kind: "model_forecast"` et ne fabrique ni mesure, ni station, ni identité
de modèle.

Cette étape récupère et normalise les données ; elle ne publie pas dans Kafka et
n’effectue aucune corrélation ou analyse Flink.

## 2. API, variables et restrictions d’usage

Le connecteur utilise l’endpoint officiel :

```text
https://api.open-meteo.com/v1/forecast
```

La requête demande les cinq variables horaires documentées par Open-Meteo :

| Variable | Signification | Unité demandée |
|---|---|---|
| `temperature_2m` | Température de l’air à 2 mètres | Celsius (`celsius`) |
| `relative_humidity_2m` | Humidité relative à 2 mètres | Unité fournie par l’API, généralement `%` |
| `precipitation` | Précipitations | Millimètres (`mm`) |
| `wind_speed_10m` | Vitesse du vent à 10 mètres | Kilomètres par heure (`kmh`) |
| `weather_code` | Code météo WMO | Code WMO, pas une unité physique |

Le connecteur demande explicitement `timezone=UTC`, `temperature_unit=celsius`,
`wind_speed_unit=kmh` et `precipitation_unit=mm`. Il conserve dans l’événement
les unités renvoyées par `hourly_units` pour les valeurs effectivement
disponibles.

La [documentation de l’API](https://open-meteo.com/en/docs) décrit l’endpoint,
les variables horaires et les unités. Le service gratuit est destiné à un usage
non commercial et ne requiert pas de clé API. Les
[conditions d’utilisation](https://open-meteo.com/en/terms) indiquent des
limites de 600 appels par minute, 5 000 par heure, moins de 10 000 par jour et
300 000 par mois pour le service gratuit, appliquées par adresse IP et
application. Elles citent la recherche publique et les contenus éducatifs parmi
les usages non commerciaux acceptables.

Le connecteur fait une requête séquentielle par lieu et poll toutes les
15 minutes par défaut : environ 96 appels par jour et par lieu en fonctionnement
continu. Ce calcul ne constitue pas une garantie de quota ; les autres
utilisateurs de la même adresse IP/application et les changements de conditions
doivent aussi être pris en compte. Aucun paramètre de clé API n’est prévu.

### Attribution

Les conditions Open-Meteo demandent l’acceptation de la licence CC BY 4.0.
L’attribution à afficher avec les données est :

> Weather data by [Open-Meteo.com](https://open-meteo.com/), licensed under
> [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

Les données sont fournies sans garantie d’exactitude ou de disponibilité ; elles
ne doivent pas être présentées comme une alerte officielle ou comme une mesure
terrain.

## 3. Configuration des lieux

L’inspection du dépôt n’a trouvé aucun lieu de surveillance configuré.
`ingestion/config.py` ne contient que le réglage de l’adresse Kafka et
`.env.example` précise que Python ne charge pas automatiquement les fichiers
`.env`. Le connecteur n’a donc **aucun lieu par défaut** : il exige que
l’utilisateur fournisse `OPEN_METEO_LOCATIONS` dans l’environnement du
processus.

La variable contient un tableau JSON non vide. Chaque objet doit avoir un
`location_id` stable, une latitude et une longitude numériques valides ; `name`
est facultatif. Les identifiants doivent être uniques.

Exemple de forme PowerShell :

```powershell
# Exemple de format seulement : coordonnées d'exemple de la documentation API,
# pas un lieu AgenticStream ni un lieu de surveillance au Maroc.
$env:OPEN_METEO_LOCATIONS = '[{"location_id":"docs-example-only","latitude":52.52,"longitude":13.41,"name":"Example from API documentation"}]'
```

Remplacez cet exemple par les localités et coordonnées vérifiées que le projet
veut surveiller. Aucune ville ni coordonnée marocaine n’est préconfigurée ou
supposée. Pour plusieurs lieux, ajoutez d’autres objets au même tableau, chacun
avec son propre `location_id`.

Le parseur rejette notamment une variable absente, un JSON invalide, un tableau
vide, un identifiant dupliqué, des propriétés inconnues ou manquantes, une
latitude hors de `[-90, 90]` et une longitude hors de `[-180, 180]`. Les noms
vides sont traités comme absents.

## 4. Architecture et flux de données

```text
OPEN_METEO_LOCATIONS (JSON fourni par l'utilisateur)
        │
        ▼
OpenMeteoConnector — une requête séquentielle par lieu
        │
        ▼
HttpClient partagé (timeouts, retries, parsing JSON)
        │
        ▼
Vérification de hourly.time, des tableaux horaires et de hourly_units
        │
        ▼
Association par index : une heure + ses valeurs + ses unités
        │
        ▼
Normalisation UTC, fingerprint et validation du schéma commun
        │
        ▼
JSON Lines retournées à l'appelant / affichées par le CLI
```

Chaque requête appelle l’endpoint `/v1/forecast` avec les coordonnées du lieu,
les cinq variables horaires, les unités explicites, `timezone=UTC` et
`forecast_days=7`. La réponse contient `hourly.time`, les tableaux de valeurs
dans `hourly` et les unités dans `hourly_units`. Le connecteur associe les
éléments par leur index : l’élément `i` de chaque tableau correspond à
`hourly.time[i]`.

Le connecteur réutilise le
[client HTTP partagé](../ingestion/http/client.py). Celui-ci fournit les
timeouts, les retries temporaires, le backoff avec jitter, la prise en compte de
`Retry-After` pour HTTP 429, la gestion des erreurs 5xx et le parsing JSON. Il
ne crée pas de seconde implémentation HTTP ni de nouvelle dépendance.

Les longueurs de tous les tableaux demandés doivent correspondre à celle de
`hourly.time`. Une structure invalide, une unité absente ou une longueur
incompatible fait échouer la réponse du lieu. Une valeur individuelle `null`
ou invalide est omise, jamais remplacée par zéro. Si une heure ne contient
aucune valeur météo exploitable, aucun événement n’est créé pour cette heure.

Si un lieu échoue, le connecteur continue les autres requêtes afin de signaler
tous les échecs du cycle, puis lève une erreur agrégée. `fetch_once()` ne
retourne alors pas une liste partielle et ne met pas à jour son cache de
dédoublonnage ; le problème ne se présente donc pas comme une collecte complète
réussie.

## 5. Normalisation et schéma d’événement

Le schéma de premier niveau reste inchangé :

```text
event_id, source, event_type, event_time, payload
```

Le connecteur valide chaque événement avec
[`ingestion/schemas/event.py`](../ingestion/schemas/event.py). Il utilise :

- `source: "open_meteo"`
- `event_type: "weather_forecast"`
- `event_time`: l’heure de validité de la prévision, convertie en UTC
- `payload.data_kind: "model_forecast"` pour distinguer ces prévisions des
  observations directes
- `payload.valid_time`: le même instant UTC que `event_time`
- `payload.retrieved_at`: l’heure UTC à laquelle la réponse du lieu a été
  récupérée
- `payload.location_id`, `latitude`, `longitude` et, si configuré,
  `location_name`
- `payload.values`: uniquement les valeurs météo disponibles et valides
- `payload.units`: les unités renvoyées pour ces valeurs par l’API
- `payload.logical_event_id` et `payload.version_fingerprint`

Exemple de **forme** (placeholders, pas des mesures réelles) :

```json
{
  "event_id": "open_meteo:<location_id>:<valid_time>:<sha256>",
  "source": "open_meteo",
  "event_type": "weather_forecast",
  "event_time": "<valid_time ISO 8601 UTC>",
  "payload": {
    "data_kind": "model_forecast",
    "location_id": "<location_id configuré>",
    "latitude": "<latitude configurée>",
    "longitude": "<longitude configurée>",
    "valid_time": "<même valid_time ISO 8601 UTC>",
    "retrieved_at": "<heure de récupération ISO 8601 UTC>",
    "logical_event_id": "open_meteo:<location_id>:<valid_time>",
    "version_fingerprint": "<sha256>",
    "values": {
      "temperature_2m": "<valeur renvoyée par l'API>"
    },
    "units": {
      "temperature_2m": "<unité renvoyée par hourly_units>"
    }
  }
}
```

Les timestamps Open-Meteo exprimés sans décalage sont interprétés en UTC, car
la requête demande `timezone=UTC`. Les timestamps avec décalage explicite sont
convertis en UTC. L’API générique interrogée ne fournit pas de timestamp
vérifié d’émission du forecast. Le connecteur n’utilise pas `generationtime_ms`
comme heure d’émission et ne crée ni heure de lancement du modèle, ni heure
d’observation, ni identifiant de modèle. Les validités futures restent des
timestamps de données ; elles ne constituent pas des observations et ne sont
pas utilisées par ce connecteur pour faire avancer un watermark Flink.

### Identité logique et versions

Pour un lieu et une heure donnés :

```text
logical_event_id = open_meteo:<location_id>:<valid_time>
```

Le fingerprint SHA-256 est calculé à partir du JSON canonique des valeurs
normalisées disponibles et de leurs unités, avec les clés triées. `retrieved_at`
est exclu. L’`event_id` ajoute ce fingerprint à l’identité logique :

```text
event_id = open_meteo:<location_id>:<valid_time>:<version_fingerprint>
```

Ainsi, des valeurs et unités identiques pour le même lieu et la même validité
produisent le même ID de version, même si `retrieved_at` change. Une modification
du forecast produit un nouvel ID tout en conservant le même
`logical_event_id`. Aucun identifiant de modèle ou d’exécution n’est ajouté car
le connecteur n’en reçoit pas de valeur qu’il puisse traiter comme un
identifiant fiable documenté.

## 6. Dédoublonnage et polling

`OpenMeteoConnector.fetch_once()` interroge les lieux dans l’ordre configuré,
normalise les heures et retourne uniquement les `event_id` non vus dans
l’instance courante. Le cache est conservé en mémoire, avec une rétention de
huit jours et une limite de 50 000 versions ; les entrées les plus anciennes
sont évincées si la limite est atteinte.

Ce mécanisme réduit les répétitions du même forecast entre pollings, mais n’est
pas durable : après redémarrage, une version peut être retournée de nouveau.
Une éviction de capacité peut également permettre le retour d’un ancien
`event_id`. Il ne s’agit ni d’une garantie exactement-une-fois ni du futur
dédoublonnage SQLite/Outbox.

Le défaut est `OPEN_METEO_POLL_INTERVAL_SECONDS=900` secondes (15 minutes).
Après chaque cycle, le polling attend cet intervalle. Le cycle continu expose
les événements comme un itérateur ; le CLI les écrit en JSON Lines sur la
sortie standard au lieu de les jeter. `Ctrl+C` arrête le polling et ferme le
client HTTP possédé par le connecteur.

## 7. Installation, configuration et exécution

Le projet utilise Python 3.11 et les dépendances déjà définies dans
[`requirements.txt`](../requirements.txt). Le connecteur utilise `requests`
via le client partagé ; `pytest` est nécessaire pour les tests. Il ne requiert
aucune dépendance supplémentaire ni Kafka.

Depuis PowerShell, à la racine du dépôt :

```powershell
py -3.11 --version
py -3.11 -m venv .venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Ne recréez l’environnement virtuel que s’il n’existe pas. Python ne charge pas
automatiquement `.env` : les paramètres ci-dessous doivent être définis dans
l’environnement du processus.

| Paramètre | Défaut | Rôle |
|---|---|---|
| `OPEN_METEO_LOCATIONS` | Aucun — obligatoire | Tableau JSON non vide des lieux décrits plus haut. |
| `OPEN_METEO_POLL_INTERVAL_SECONDS` | `900` | Intervalle positif en secondes. |
| `HTTP_CONNECT_TIMEOUT_SECONDS` | `5` | Timeout connexion du client HTTP partagé. |
| `HTTP_READ_TIMEOUT_SECONDS` | `20` | Timeout lecture du client HTTP partagé. |
| `HTTP_MAX_ATTEMPTS` | `5` | Nombre maximal de tentatives HTTP. |
| `HTTP_BACKOFF_BASE_SECONDS` | `1` | Base du backoff exponentiel avec jitter. |
| `HTTP_BACKOFF_MAX_SECONDS` | `30` | Plafond du backoff exponentiel ; `Retry-After` est utilisé pour HTTP 429. |

Définissez les lieux et lancez une récupération unique :

```powershell
$env:OPEN_METEO_LOCATIONS = '[{"location_id":"docs-example-only","latitude":52.52,"longitude":13.41,"name":"Example from API documentation"}]'
.\.venv\Scripts\python.exe -m ingestion.connectors.open_meteo --once
```

Ce point est l’exemple de coordonnées affiché par la documentation Open-Meteo ;
ce n’est pas un lieu AgenticStream. Remplacez-le par des coordonnées validées
avant toute collecte destinée au projet.

Pour le polling continu, arrêté par `Ctrl+C` :

```powershell
.\.venv\Scripts\python.exe -m ingestion.connectors.open_meteo
```

Pour remplacer l’intervalle sans modifier l’environnement :

```powershell
.\.venv\Scripts\python.exe -m ingestion.connectors.open_meteo --poll-interval 300
```

`--once` réalise un cycle et imprime une ligne JSON par événement. Sans cette
option, le CLI imprime les nouvelles lignes JSON après chaque cycle ; les logs
de statut et d’erreur sont séparés de ces lignes. Les erreurs de configuration
ou de collecte sont signalées et le processus retourne un code d’échec en mode
unique ; en polling continu, elles sont journalisées et le cycle suivant est
tenté après l’attente configurée.

## 8. Fichiers et tests

- [`ingestion/connectors/open_meteo.py`](../ingestion/connectors/open_meteo.py)
  contient le modèle `OpenMeteoLocation`, le parseur JSON des lieux, la
  normalisation horaire, `OpenMeteoConnector`, le polling et le CLI.
- [`ingestion/http/client.py`](../ingestion/http/client.py) centralise les
  requêtes HTTP, timeouts, retries et parsing JSON.
- [`ingestion/schemas/event.py`](../ingestion/schemas/event.py) valide
  l’enveloppe commune.
- [`tests/test_open_meteo_connector.py`](../tests/test_open_meteo_connector.py)
  contient les réponses simulées et les tests hors ligne.

Exécutez les tests du connecteur avec :

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\test_open_meteo_connector.py
```

Ils couvrent les configurations d’un ou plusieurs lieux, les variables et
unités, l’association index par index, UTC et `event_time=valid_time`, les
champs absents ou invalides, les erreurs de structure et de longueur, les
erreurs réseau/HTTP, la stabilité et le changement des versions, le cache
borné, la configuration du polling, l’arrêt et la validation du schéma commun.
Les clients HTTP sont simulés : aucun test n’appelle l’API réelle et aucun test
ne publie dans Kafka.

## 9. Limites et étapes ultérieures

- Les appels sont séquentiels, un par lieu. Une erreur sur un lieu fait échouer
  le cycle complet de `fetch_once()` ; les événements des autres lieux de ce
  cycle ne sont pas retournés. Le cycle suivant pourra les récupérer à nouveau,
  car le cache n’a pas été mis à jour.
- Le cache en mémoire est limité et perdu à l’arrêt du processus.
- Le connecteur renvoie les prévisions obtenues par l’API ; il ne vérifie pas
  leur exactitude et ne les présente pas comme des observations.
- Il n’y a pas de configuration de lieu officielle dans le dépôt ; les
  coordonnées pour le suivi initial au Maroc restent à fournir et valider.
- SQLite Outbox, publication Kafka vers `data.raw`, Flink, les jointures
  géographiques et temporelles, et le connecteur GDACS restent des étapes
  futures. Les prévisions futures devront rester séparées du watermark des
  événements observés, comme décrit dans la
  [spécification consolidée](phase-2-ingestion-specification.md).
