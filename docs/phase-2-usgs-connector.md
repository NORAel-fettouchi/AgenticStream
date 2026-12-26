# Connecteur USGS — Phase 2

## 1. Objectif

AgenticStream utilise les flux USGS pour collecter des séismes observés à
l’échelle mondiale. Le connecteur choisit par défaut le flux `all_hour` afin de
conserver aussi les événements qui ne sont pas classés « significatifs » par la
source. Cela laisse au projet la possibilité d’étudier ultérieurement des
regroupements ou d’appliquer ses propres critères.

Dans la plateforme multi-source prévue, ces observations pourront être mises en
contexte avec les prévisions Open-Meteo et les notifications GDACS. Ces sources
ne constituent pas nécessairement des confirmations indépendantes et une
association entre elles ne démontre pas de causalité. Le connecteur USGS ne
constitue pas à lui seul un système d’alerte.

## 2. API USGS et données lues

Le flux configuré par défaut est le [flux GeoJSON des séismes de la dernière
heure](https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson).
Il renvoie une `FeatureCollection` avec un tableau `features`. La documentation
USGS indique que les flux récapitulatifs sont actualisés environ chaque minute ;
le connecteur interroge le flux toutes les 60 secondes par défaut.

Le connecteur envoie l’en-tête `Accept: application/geo+json` et utilise le
client HTTP partagé. Aucun paramètre de clé API n’est défini par ce connecteur.
La spécification du projet ne fixe pas de quota numérique USGS : il ne faut pas
interpréter cela comme la garantie qu’il n’existe aucune restriction. Le polling
est configurable et doit rester raisonnable.

| Champ source | Utilisation |
|---|---|
| `feature.id` | Identifiant natif nécessaire à l’identité de l’événement. |
| `properties.time` | Heure d’origine du séisme, en millisecondes depuis l’époque Unix. |
| `properties.updated` | Heure de mise à jour du catalogue, si valide ; elle ne remplace pas l’heure d’origine. |
| `properties.mag` | Magnitude, si disponible et numérique. |
| `properties.magType` | Type de magnitude, si disponible. |
| `properties.place` | Texte de localisation, si disponible. |
| `properties.url` | URL de la page source, si disponible. |
| `geometry.coordinates` | Coordonnées GeoJSON `[longitude, latitude, profondeur]` ; la profondeur est exprimée en kilomètres lorsqu’elle est fournie. |

Les champs nécessaires à l’identité, à l’heure d’origine et aux coordonnées
doivent être valides. Les valeurs facultatives absentes ou invalides — par
exemple magnitude, profondeur ou date de mise à jour — sont omises plutôt que
remplacées par des valeurs fabriquées.

## 3. Architecture et normalisation

Le flux de traitement est :

```text
USGS all_hour.geojson
        │
        ▼
HttpClient partagé (timeouts, retries, parsing JSON)
        │
        ▼
Validation de la FeatureCollection
        │
        ▼
Normalisation et validation du schéma commun
        │
        ▼
fetch_once() retourne les nouvelles versions
```

Le client partagé applique les timeouts et retries documentés dans sa
[documentation du client HTTP](../ingestion/http/client.py). Il retente les
erreurs réseau temporaires, les réponses HTTP 429 et 5xx ; il respecte
`Retry-After` lorsqu’il peut le lire. Les erreurs HTTP 4xx permanentes et les
erreurs de parsing sont signalées explicitement. Les journaux du client
n’exposent que l’hôte, pas le chemin complet ni les valeurs de query string.

Le connecteur exige une GeoJSON `FeatureCollection` contenant une liste
`features`. Une structure globale invalide lève `UsgsConnectorError`. Chaque
feature est normalisée séparément ; une feature dont l’ID, le timestamp
d’origine ou le point/les coordonnées ne sont pas valides est ignorée avec un
log d’avertissement. L’événement normalisé est ensuite vérifié par le validateur
commun, sans changer le schéma existant :

```text
event_id, source, event_type, event_time, payload
```

`repository` reste un champ optionnel défini par le schéma commun.

### Timestamps

- `event_time` est dérivé de `properties.time` et converti en ISO 8601 UTC avec
  le suffixe `Z`. Il représente l’heure d’origine du séisme.
- `payload.source_updated_at`, lorsqu’il est valide, est dérivé de
  `properties.updated` et représente une révision du catalogue.
- `payload.retrieved_at` est l’heure UTC à laquelle le connecteur traite la
  réponse. Une même valeur est utilisée pour les features d’un même polling.

### Identités et versions

- `payload.logical_event_id` vaut `usgs:<native_id>` et identifie le séisme
  indépendamment de ses révisions.
- Le connecteur construit un fingerprint SHA-256 du contenu normalisé canonique
  (heure d’origine et payload source). `retrieved_at` et le fingerprint
  lui-même sont exclus de ce contenu.
- `payload.version_fingerprint` contient ce fingerprint.
- `event_id` vaut `usgs:<native_id>:<version_fingerprint>`. Une correction
  modifiant le contenu normalisé produit donc un nouvel `event_id` tout en
  conservant le même `logical_event_id`.

Le payload normalisé comprend `logical_event_id`, `native_id`, `longitude` et
`latitude`, ainsi que les champs facultatifs disponibles : `depth_km`,
`magnitude`, `magnitude_type`, `place`, `source_url` et
`source_updated_at`. Il comprend également `retrieved_at` et
`version_fingerprint`.

### Doublons

Chaque instance de `UsgsConnector` garde en mémoire les `event_id` déjà
retournés et supprime les répétitions pendant une rétention de deux heures.
Cela convient à la fenêtre glissante répétée du flux, mais cette déduplication
n’est pas persistante : après redémarrage, une version peut être retournée de
nouveau. Le connecteur marque une version comme vue avant de la retourner ; si
un consommateur échoue ensuite à la stocker, le cache ne la remet pas en file
pendant sa rétention. Une révision avec un nouveau fingerprint est conservée
comme nouvelle version.

## 4. Code et responsabilités

- [`ingestion/connectors/usgs.py`](../ingestion/connectors/usgs.py) contient la
  configuration, la normalisation, le polling et le CLI.
  - `normalize_feature(...)` transforme et valide une feature USGS.
  - `UsgsConnector.fetch_once()` récupère un flux, normalise ses features et
    retourne les nouvelles versions.
  - `UsgsConnector.run_polling(...)` répète les appels à `fetch_once()` jusqu’à
    l’arrêt demandé et journalise les erreurs récupérables.
  - `main(...)` expose les options de ligne de commande.
- [`ingestion/connectors/__init__.py`](../ingestion/connectors/__init__.py)
  identifie le package de connecteurs.
- [`ingestion/http/client.py`](../ingestion/http/client.py) fournit les
  requêtes HTTP communes, les retries et le parsing JSON.
- [`ingestion/schemas/event.py`](../ingestion/schemas/event.py) valide le
  schéma d’événement commun.
- [`tests/test_usgs_connector.py`](../tests/test_usgs_connector.py) vérifie le
  comportement du connecteur avec des réponses et clients simulés.

## 5. Installation et configuration

Le projet utilise Python 3.11. Depuis PowerShell, à la racine du dépôt,
vérifiez la version. Exécutez la commande de création seulement si `.venv`
n’existe pas encore ; puis activez l’environnement et installez les dépendances
du projet :

```powershell
py -3.11 --version
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip check
```

La dépendance directe du connecteur HTTP est `requests==2.32.5`. `pytest` est
utilisé pour les tests. `confluent-kafka` figure dans les dépendances générales
du projet, mais le connecteur USGS ne l’importe ni ne publie dans Kafka.

| Paramètre | Défaut | Description |
|---|---:|---|
| `USGS_FEED_URL` | `https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson` | URL du flux GeoJSON. |
| `USGS_POLL_INTERVAL_SECONDS` | `60` | Délai positif, en secondes, attendu après chaque polling. |
| `HTTP_CONNECT_TIMEOUT_SECONDS` | `5` | Timeout de connexion du client HTTP partagé. |
| `HTTP_READ_TIMEOUT_SECONDS` | `20` | Timeout de lecture du client HTTP partagé. |
| `HTTP_MAX_ATTEMPTS` | `5` | Nombre maximal de tentatives HTTP. |
| `HTTP_BACKOFF_BASE_SECONDS` | `1` | Base du backoff exponentiel avec jitter. |
| `HTTP_BACKOFF_MAX_SECONDS` | `30` | Plafond du backoff exponentiel ; un `Retry-After` valide est utilisé pour HTTP 429. |

Les paramètres USGS peuvent aussi être remplacés par les options CLI
`--feed-url` et `--poll-interval`. Les paramètres du client HTTP partagé sont
lus depuis l’environnement. Le connecteur rejette un intervalle de polling
non numérique, non fini ou inférieur ou égal à zéro.

Les variables sont lues dans l’environnement du processus ; le connecteur ne
charge pas automatiquement un fichier `.env`. Sous PowerShell, définissez-les
avec `$env:NOM = "valeur"` avant de lancer Python.

## 6. Exécution

Exécutez les commandes depuis la racine du projet. Elles utilisent directement
le Python de l’environnement virtuel Windows :

```powershell
.\.venv\Scripts\python.exe -m ingestion.connectors.usgs --once
```

Le mode `--once` affiche sur la sortie standard une ligne JSON par événement
normalisé nouvellement retourné. Si aucun événement n’est disponible, aucune
ligne d’événement n’est imprimée ; les messages de diagnostic sont journalisés
séparément.

Pour démarrer le polling continu, arrêté avec `Ctrl+C` :

```powershell
.\.venv\Scripts\python.exe -m ingestion.connectors.usgs
```

Ce mode journalise les compteurs et erreurs de polling. Dans l’implémentation
actuelle, le CLI continu ne transmet ni n’affiche les événements retournés par
`fetch_once()` ; pour consommer les événements dans un autre composant, appelez
cette méthode directement.

Exemple d’overrides dans PowerShell :

```powershell
$env:USGS_FEED_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"
$env:USGS_POLL_INTERVAL_SECONDS = "60"
.\.venv\Scripts\python.exe -m ingestion.connectors.usgs --once
```

## 7. Tests

Depuis la racine du projet :

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\test_usgs_connector.py
```

Les tests utilisent un faux client HTTP et des fixtures GeoJSON ; ils ne
contactent pas USGS. Ils couvrent notamment la normalisation de plusieurs
features, les timestamps UTC, les coordonnées et champs facultatifs, les
identités de version, les doublons entre pollings, les erreurs de structure,
les erreurs HTTP/réseau propagées, les intervalles configurables et l’arrêt
propre du polling.

Ces tests simulés ne valident pas l’accès réseau réel, la disponibilité du flux
USGS ni une publication Kafka. Aucun test d’intégration live n’est fourni par
ce connecteur.

## 8. Limites et étapes ultérieures

- Le connecteur **ne publie pas dans Kafka**. Il n’utilise ni producteur Kafka,
  ni SQLite, ni Outbox. Le schéma et les topics Kafka restent inchangés.
- Le cache de doublons est volatile et limité à deux heures ; il ne garantit
  pas la déduplication après redémarrage. La déduplication persistante par
  Outbox/SQLite et le dispatcher Kafka sont des étapes ultérieures prévues par
  la [spécification Phase 2](phase-2-ingestion-specification.md).
- Le mode continu du CLI jette actuellement la liste retournée après chaque
  polling ; seul `--once` affiche les événements. Comme les versions sont
  marquées vues par `fetch_once()` avant leur retour, le mode continu n’est pas
  un sink d’ingestion et peut perdre les événements qu’il récupère. Une
  intégration à un consommateur durable ou à l’Outbox reste à réaliser.
- La normalisation requiert une feature ponctuelle GeoJSON valide. Les champs
  facultatifs absents ou invalides sont omis ; une feature sans ID, heure
  d’origine ou coordonnées valides est ignorée.
- Les connecteurs Open-Meteo et GDACS ainsi que le traitement Flink et les
  corrélations multi-sources ne sont pas implémentés dans cette étape.

Pour les décisions et hypothèses communes aux trois sources, consultez la
[spécification consolidée de la Phase 2](phase-2-ingestion-specification.md).
