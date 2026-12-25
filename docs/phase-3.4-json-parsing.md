# Phase 3.4 — Parsing et validation JSON dans PyFlink

## Pourquoi cette étape

Le smoke test de la Phase 3.3 lisait les valeurs UTF-8 de `data.raw` et les
affichait sans les interpréter. Cette étape transforme chaque valeur en objet
JSON, applique le schéma commun déjà utilisé par l'ingestion, puis distingue
les événements acceptés des messages rejetés. Un message incorrect ne doit
pas arrêter le job, et son rejet doit rester visible.

Cette étape n'ajoute ni topic DLQ, ni écriture Kafka, ni watermark, fenêtre,
corrélation, checkpoint ou infrastructure.

## Architecture et flux

```text
KafkaSource (configuration Phase 3.3 conservée)
  kafka:19092 / data.raw / agenticstream-flink-smoke
  earliest -> latest borné / SimpleStringSchema
                |
                v
       parse_event_record()
          /            \
    valid JSON      rejet JSON avec
    VALID_EVENT     reason + empreinte
          |             |
   print sink       print sink
```

Le source conserve les paramètres de connexion du smoke test existant :
`kafka:19092`, topic `data.raw`, groupe `agenticstream-flink-smoke`, offsets
du plus ancien disponible jusqu'au dernier offset observé au démarrage, et
`SimpleStringSchema`. Il continue d'utiliser `WatermarkStrategy.no_watermarks()`.

`streaming/event_parser.py` sépare le parsing du job : `parse_event()` renvoie
l'événement inchangé ou lève `EventParseError`; `parse_event_record()` convertit
ce résultat en tuple PyFlink `(valid|rejected, JSON)`. Le job filtre ensuite
ces tuples vers deux sorties `print` distinctes. Les rejets sont du JSON dans
les logs de tâche, pas des événements Kafka.

## Schéma commun réutilisé

Le parser appelle `deserialize_event()` et `serialize_event()` depuis
[`ingestion/schemas/event.py`](../ingestion/schemas/event.py). Il ne crée pas
un second format d'événement.

Champs obligatoires au premier niveau : `event_id`, `source`, `event_type`,
`event_time`, `payload`. `repository` reste facultatif. Le schéma existant
refuse les autres champs de premier niveau; tous les détails propres aux
sources restent dans `payload`, qui est préservé comme objet JSON sans
normalisation commune.

Règles appliquées :

- `event_id` et `event_type` sont des chaînes non vides.
- `source` doit être exactement `usgs`, `gdacs` ou `open_meteo`.
- `event_time` doit être une date ISO 8601 analysable par le validateur commun
  et inclure un fuseau horaire.
- `payload` doit être un objet JSON. Aucun ensemble de clés commun aux trois
  payloads n'est imposé.
- `repository`, s'il existe, et tous les champs du payload sont conservés.
- Le validateur commun demeure la source de vérité pour les champs communs;
  l'ensemble de sources accepté est le contrôle additionnel requis par ce job.

Le job ne traduit pas `event_time` en timestamp Flink et n'utilise pas le
timestamp Kafka pour le traitement : l'horodatage événementiel est hors
périmètre de cette étape.

## Rejets et identifiabilité

Les causes traitées incluent JSON mal formé, UTF-8 invalide, champs communs
absents ou de type/valeur incorrects, source non autorisée, date invalide ou
sans fuseau et payload non objet. Les valeurs `NaN`/infinies qui ne peuvent
pas être sérialisées conformément au producteur sont également rejetées.

La sortie `REJECTED_EVENT` contient :

- `reason` : diagnostic de validation.
- `raw_sha256` : empreinte des octets reçus pour retrouver le message exact.
- `raw_length_bytes` : taille du message brut.
- `raw_preview` : aperçu plafonné à 256 caractères.

L'aperçu permet un diagnostic rapide, mais peut contenir une partie du contenu
source. Le source utilise le désérialiseur valeur-seule du smoke test et ne
transmet donc pas partition/offset au parser. Des occurrences strictement
identiques ont la même empreinte. Une DLQ et l'ajout de métadonnées Kafka ne
sont pas introduits dans cette phase.

## Fichiers créés et modifiés

- Créé [`streaming/event_parser.py`](../streaming/event_parser.py) : parser
  réutilisable basé sur le schéma commun et classificateur des rejets.
- Modifié [`streaming/jobs/kafka_source_smoke.py`](../streaming/jobs/kafka_source_smoke.py) :
  conserve la source Kafka et route l'affichage vers `VALID_EVENT` et
  `REJECTED_EVENT`.
- Créé [`tests/test_flink_event_parser.py`](../tests/test_flink_event_parser.py) :
  tests hors ligne des trois sources, erreurs et préservation des champs.
- Créé ce document.

Aucune dépendance n'a été ajoutée. Le code d'ingestion, l'Outbox, les
producteurs, Compose, les topics et le volume Kafka ne sont pas modifiés.

## Commandes PowerShell

Depuis la racine du dépôt, les tests unitaires hors ligne et la suite complète
s'exécutent avec le Python 3.11 existant :

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\test_flink_event_parser.py
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m pip check
git diff --check
```

Pour le job PyFlink, Docker Desktop et Kafka doivent être actifs, et le broker
doit être joignable sur le réseau `agenticstream_default`. La racine du dépôt
est montée en lecture seule afin que le conteneur importe le parser sans
modifier les fichiers de l'hôte :

```powershell
$repo = (Get-Location).Path
docker run --rm --network agenticstream_default `
  --mount "type=bind,source=$repo,target=/workspace,readonly" `
  --env PYTHONPATH=/workspace `
  --entrypoint python `
  agenticstream-pyflink-runtime:2.3.1 `
  /workspace/streaming/jobs/kafka_source_smoke.py
```

Un lancement réussi affiche les événements valides avec le préfixe
`VALID_EVENT` et chaque rejet avec `REJECTED_EVENT` et son motif. Le source est
borné; il quitte après avoir atteint les derniers offsets observés au démarrage.
Si aucune ligne n'est affichée, vérifier qu'il y a des messages dans
`data.raw` et que les offsets bornés contiennent des enregistrements.

## Résultats réellement obtenus

- Tests du parser : **24 passed**.
- Suite pytest complète : **227 passed**.
- `pip check` du virtualenv Python 3.11 : **No broken requirements found**.
- `git diff --check` : passé.
- Imports PyFlink 2.3.1/KafkaSource dans l'image runtime : passés.
- Le job borné contre Kafka a été lancé, mais **n'a pas terminé ni produit de
  résultat vérifiable**. Après plusieurs minutes, le conteneur PyFlink était
  toujours actif et les healthchecks du broker expiraient. `docker stats`
  observait environ 290 % CPU pour le conteneur PyFlink et 108 % pour Kafka;
  les mémoires observées étaient environ 373 MiB et 488 MiB respectivement.
  Docker Desktop a ensuite signalé qu'il était « manually paused ». La commande
  `docker stop` a échoué parce que le daemon était en pause; le processus client
  PowerShell a été interrompu, mais l'état final du conteneur ne pouvait plus
  être vérifié depuis le daemon.

Le résultat d'exécution Kafka est donc **non validé**. Ne pas interpréter le
passage des tests unitaires comme une preuve du bon fonctionnement de la
topologie PyFlink contre Kafka. Après reprise de Docker Desktop, vérifier l'état
des conteneurs, attendre que Kafka redevienne sain, puis relancer la commande
ci-dessus. Ne pas supprimer le volume `kafka-data`.

## Limites et suite

- Le parsing ne valide pas les champs spécifiques à une source, les unités,
  les coordonnées ni les couples source/type au-delà des règles demandées.
- Le rejet est seulement affiché dans les logs; il n'est ni persisté ni envoyé
  dans un topic.
- Le smoke job affiche seulement les messages présents dans la plage bornée.
  Il ne vérifie pas un flux continu ou les garanties de reprise.
- La consommation Kafka réelle doit être retestée quand Docker Desktop et le
  healthcheck Kafka seront disponibles. Watermarks, fenêtres, corrélation,
  checkpoints et sinks restent des phases distinctes.
