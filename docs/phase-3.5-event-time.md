# Phase 3.5 — Event Time

## Objectif

Cette phase prépare les événements validés par le parser de la Phase 3.4 à un
traitement event-time dans PyFlink. Elle convertit `event_time` en UTC et en
millisecondes depuis l'epoch, tout en conservant le message original. Elle
n'ajoute ni watermark, fenêtre, corrélation ou sink Kafka.

## Architecture

```text
Kafka data.raw
     |
     v
parse_event_time_record()
  | valid                         | rejet
  v                               v
événement original +             reason, empreinte,
métadonnées event-time           taille et aperçu
  |
  v
assign_timestamps_and_watermarks(
  WatermarkStrategy.no_watermarks()
)
  |
  v
print VALID_EVENT
```

Le job continue de réutiliser le schéma et la validation de
`ingestion/schemas/event.py` via le parser existant. Les messages rejetés
restent identifiables et sont envoyés au flux de logs `REJECTED_EVENT`.
L'événement valide n'est pas modifié : la sortie l'enveloppe ainsi :

```json
{
  "event": {
    "event_id": "sample:event:version",
    "source": "gdacs",
    "event_type": "disaster_notification",
    "event_time": "2026-12-25T13:00:00+01:00",
    "payload": {"source_detail": {"preserve": [1, 2, 3]}}
  },
  "event_time": {
    "original": "2026-12-25T13:00:00+01:00",
    "utc": "2026-12-25T12:00:00Z",
    "epoch_millis": 1798200000000
  }
}
```

Cette enveloppe est une représentation de traitement, pas un changement du
schéma commun ni du message publié dans Kafka. `epoch_millis` est extrait par
le timestamp assigner PyFlink pour affecter un timestamp au record valide.
La stratégie `no_watermarks()` n'émet aucun watermark; aucune fenêtre ou
progression event-time n'est configurée dans cette phase.

## Normalisation et sémantique temporelle

`streaming/event_time.py` fournit `normalize_event_time()`. La fonction exige
une chaîne ISO 8601 avec fuseau horaire, conserve exactement la chaîne source,
convertit l'instant vers UTC (`Z`) et calcule un entier epoch en millisecondes.
Les fractions plus fines que la milliseconde sont tronquées pour la valeur
epoch, la valeur originale restant intacte. Les valeurs qui ne peuvent pas
être représentées comme un instant UTC par `datetime` sont rejetées.

Exemples équivalents :

| Valeur source | UTC normalisé |
| --- | --- |
| `2026-12-25T12:00:00Z` | `2026-12-25T12:00:00Z` |
| `2026-12-25T13:00:00+01:00` | `2026-12-25T12:00:00Z` |
| `2026-12-25T07:00:00-05:00` | `2026-12-25T12:00:00Z` |

La date représente toujours la sémantique fournie par la source :

- **USGS** : l'heure d'origine du séisme.
- **GDACS** : l'heure de notification ou de mise à jour de l'alerte, qui ne
  correspond pas nécessairement au début du phénomène.
- **Open-Meteo** : l'heure de validité de la prévision, qui peut être future.

La date Open-Meteo future est conservée et reçoit elle aussi un timestamp
event-time. Comme cette phase n'émet aucun watermark et ne crée pas de fenêtre,
elle ne peut pas faire avancer un watermark USGS. Une future stratégie de
watermarks/corrélation devra traiter explicitement la séparation des sources.

Une date invalide, sans timezone ou impossible à normaliser produit un rejet
avec motif et détails d'identification. Elle ne termine pas le job.

## Fichiers concernés

- Créé `streaming/event_time.py` : validation temporelle, conversion UTC/epoch
  et extraction de l'epoch pour PyFlink.
- Modifié `streaming/event_parser.py` : nouveau chemin de validation
  `parse_event_time_record()` et réutilisation du format de rejet existant.
- Modifié `streaming/jobs/kafka_source_smoke.py` : enrichit les événements
  valides et leur assigne un timestamp PyFlink sans watermarks.
- Créé `tests/test_flink_event_time.py` : tests hors ligne des offsets,
  conversions, trois sources, erreurs, forecast futur et préservation des
  données.
- Créé ce document.

Aucune dépendance n'a été ajoutée. L'ingestion, l'Outbox, les topics Kafka,
`docker-compose.yml` et les schémas communs ne sont pas modifiés.

## Commandes

Depuis la racine du dépôt, dans PowerShell :

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\test_flink_event_time.py tests\test_flink_event_parser.py
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m pip check
git diff --check
```

Pour exécuter le job avec l'image PyFlink existante, Docker Desktop et Kafka
doivent être démarrés et le réseau `agenticstream_default` doit être
disponible :

```powershell
$repo = (Get-Location).Path
docker run --rm --network agenticstream_default `
  --mount "type=bind,source=$repo,target=/workspace,readonly" `
  --env PYTHONPATH=/workspace `
  --entrypoint python `
  agenticstream-pyflink-runtime:2.3.1 `
  /workspace/streaming/jobs/kafka_source_smoke.py
```

Les événements valides apparaissent dans les logs `VALID_EVENT`, avec
l'événement original et les champs temporels normalisés. Les messages rejetés
apparaissent sous `REJECTED_EVENT`.

## Résultats vérifiés

- Tests Phase 3.5 et parser Phase 3.4 : **39 passed**.
- Suite complète : **242 passed**.
- `python -m pip check` : **No broken requirements found**.
- Compilation des modules Python modifiés : réussie.
- `git diff --check` : exécuté après la création du document.
- Aucun test unitaire ne nécessite Kafka ou Docker. Le job conteneurisé n'a
  pas été lancé dans cette phase; l'affectation du timestamp avec PyFlink
  contre le runtime doit donc être vérifiée séparément.

## Limites et suite

- Le traitement s'arrête à l'affectation de timestamps. Il n'émet pas de
  watermarks et ne configure ni fenêtres, ni corrélation, ni sinks.
- La sortie est une enveloppe de diagnostic/runtime imprimée dans les logs,
  pas un nouveau format publié ou persisté.
- La valeur epoch est à la précision milliseconde; l'horodatage source complet
  est conservé dans `event_time.original` et dans l'enveloppe originale.
- La prochaine étape pourra définir une stratégie de watermarks et de
  traitement tardif, puis des fenêtres/corrélations, en tenant compte des
  sémantiques différentes de USGS, GDACS et Open-Meteo.
