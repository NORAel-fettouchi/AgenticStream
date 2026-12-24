# AgenticStream — Spécification technique consolidée : ingestion multi-source

## Statut et périmètre

Cette spécification décrit la prochaine phase d’ingestion de données. L’architecture est acceptée en principe, mais l’implémentation reste en attente d’une approbation explicite.

Ce document ne modifie pas les topics Kafka, le schéma d’événement existant, ni la configuration KRaft. Il ne spécifie pas encore la mise en œuvre de Flink, du stockage historique, du ML ou des agents.

## 1. Architecture cible

Trois connecteurs Python 3.11 indépendants interrogent USGS, Open-Meteo et GDACS. Chaque connecteur transforme ses données en événements conformes au schéma existant, puis les inscrit dans un outbox SQLite local. Un seul processus de dispatch publie les événements en attente vers le topic existant `data.raw`, au moyen du producteur Kafka et de la validation déjà présents.

```mermaid
flowchart LR
    U[Connecteur USGS]
    O[Connecteur Open-Meteo]
    G[Connecteur GDACS RSS]

    U --> H[Timeouts HTTP, retries et parsing]
    O --> H
    G --> H

    H --> N[Normalisation et identités de version]
    N --> Q[(Outbox SQLite transactionnel)]
    Q --> D[Dispatcher unique]
    D -->|data.raw| K[(Broker Kafka KRaft existant)]
    K --> F[Futur job Flink]
    F --> C[data.cleaned]
    F --> X[data.features / events.detected]
```

Les connecteurs peuvent écrire dans le même outbox, mais un seul dispatcher publie. Au démarrage, les connecteurs tournent comme processus Python sur l’hôte Windows afin d’éviter des conteneurs supplémentaires. SQLite et les mécanismes de retry utilisent la bibliothèque standard. Une dépendance HTTP légère, `requests`, est proposée.

## 2. Sources et choix du flux USGS

### USGS : tous les séismes ou séismes significatifs

La documentation USGS fournit notamment les flux [all-hour GeoJSON](https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson) et [significant-hour GeoJSON](https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/significant_hour.geojson).

- Le flux **`all_hour.geojson` est le choix par défaut**. Il évite de filtrer les séismes avant que le projet puisse appliquer ses propres seuils et détecter, par exemple, des regroupements ou de l’activité locale.
- Le flux **`significant_hour.geojson`** reste disponible comme choix explicite pour une démonstration à volume réduit ou une comparaison. Il applique le classement « significant » défini par la source. Ne pas supposer que cette catégorie équivaut à un seuil de magnitude particulier.
- La configuration doit sélectionner explicitement le flux et journaliser ce choix. Aucun filtre silencieux ne doit restreindre l’ingestion aux seuls événements significatifs.
- Ces flux couvrent une fenêtre glissante répétée ; la déduplication est donc nécessaire. USGS indique une mise à jour des flux récapitulatifs chaque minute.

Références : [flux GeoJSON USGS](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php), [documentation FDSN](https://earthquake.usgs.gov/fdsnws/event/1/).

### Open-Meteo

Fournit des estimations et prévisions météorologiques modélisées pour des coordonnées configurables. Il ne s’agit pas de mesures indépendantes de stations météorologiques. L’API gratuite n’exige pas de clé pour l’usage non commercial ; les limites publiées sont **600 appels/minute, 5 000/heure et 10 000/jour**. La recherche publique et l’enseignement sont mentionnés comme usages acceptables, avec attribution CC BY 4.0.

Références : [documentation API](https://open-meteo.com/en/docs), [conditions d’utilisation](https://open-meteo.com/en/terms).

### GDACS

Le flux RSS public vérifié est [`https://www.gdacs.org/xml/rss.xml`](https://www.gdacs.org/xml/rss.xml). Il fournit des notifications mondiales de catastrophes, des niveaux d’alerte, des identifiants d’événement et d’épisode, des dates, des pays concernés, ainsi que des informations géographiques GeoRSS.

Les conditions consultées ne publient pas de limite numérique de requêtes. Utiliser un intervalle prudent de 5 à 10 minutes comme valeur initiale du projet, et non comme limite garantie par GDACS. Le flux RSS annonce « public domain » ; certaines ressources d’événement précisent une attribution UE CC BY 4.0.

GDACS est un cadre de coopération ONU-UE, mais ses propres conditions précisent que ses notifications et estimations sont indicatives, peuvent comporter des erreurs et ne remplacent pas les alertes des autorités nationales. Elles ne doivent pas être présentées comme des avertissements officiels à la population.

Références : [flux GDACS](https://www.gdacs.org/xml/rss.xml), [conditions GDACS](https://www.gdacs.org/About/termofuse.aspx).

## 3. Correspondance sources → événements

Chaque enregistrement source produit un événement distinct. Les réponses horaires Open-Meteo sont décomposées en un événement par lieu et par heure de validité.

| Source | `source` / `event_type` | Sens de `event_time` | Contenu notable de `payload` | Identité logique |
|---|---|---|---|---|
| USGS | `usgs` / `earthquake_observed` | Heure d’origine du séisme | ID natif, magnitude, longitude, latitude, profondeur, lieu, date de mise à jour source et URL si fournie | ID natif USGS |
| Open-Meteo | `open_meteo` / `weather_forecast` | Heure de validité de la prévision | Identifiant de lieu, `valid_time`, variables et unités, `retrieved_at` | Identifiant de lieu configuré + heure de validité |
| GDACS | `gdacs` / `disaster_notification` | Heure de publication ou de mise à jour de la notification | Type, ID d’événement et d’épisode, niveau d’alerte, dates actives, pays, géométrie disponible et dates de publication/mise à jour | Type d’événement + ID d’événement + ID d’épisode |

## 4. Schéma, identités et timestamps

Le schéma de premier niveau reste inchangé :

`event_id`, `source`, `event_type`, `event_time`, `payload`, ainsi que `repository` optionnel.

`logical_event_id`, les détails de version et les timestamps spécifiques à une source vont dans `payload`. `event_id` identifie une version précise, tandis que `payload.logical_event_id` identifie l’événement ou le créneau sous-jacent.

### Sémantique temporelle

- **USGS :** `event_time` est l’heure d’origine. `payload.source_updated_at`, si présente, indique une révision du catalogue, pas l’origine du séisme.
- **Open-Meteo :** `event_time` est le temps de validité de la prévision. La réponse générique ne fournit pas de timestamp vérifié d’émission/exécution du modèle. Ne pas en fabriquer et ne pas utiliser le temps de génération de la réponse comme heure d’émission. `payload.retrieved_at` représente la première observation par le connecteur d’une version distincte.
- **GDACS :** `event_time` est l’heure de mise à jour (`datemodified`), à défaut `pubDate`. Ces champs ne sont pas nécessairement l’heure de début de l’aléa. Conserver les dates fournies de début/fin dans `payload.active_from` et `payload.active_to`; conserver une heure d’occurrence/onset si la source en fournit une fiable.
- Tous les timestamps sont convertis en UTC avec fuseau explicite.

### Identité logique et identité de version

Le fingerprint de version SHA-256 est calculé sur le contenu source normalisé. Les timestamps sont normalisés en UTC, les unités sont cohérentes et les champs volatils liés au polling, tels que `retrieved_at`, sont exclus.

- **USGS :** `logical_event_id = usgs:<native_event_id>`. Le timestamp de mise à jour source, combiné au contenu normalisé, distingue les versions. Une correction du catalogue devient une nouvelle version du même séisme.
- **Open-Meteo :** `logical_event_id = open_meteo:<location_id>:<valid_time>`. Un fingerprint des valeurs météo, unités et éventuel identifiant de modèle réellement fourni distingue les versions d’un même créneau.
- **GDACS :** `logical_event_id = gdacs:<event_type>:<event_id>:<episode_id>`. `datemodified` et le contenu normalisé distinguent les révisions ; utiliser le fingerprint seul si la date est absente.

L’`event_id` de premier niveau est qualifié par la source et dérivé de l’identité logique et du fingerprint. La base vérifie l’identité complète afin de détecter toute collision éventuelle d’une représentation abrégée.

### Timestamp des messages Kafka

Le timestamp Kafka est une métadonnée d’arrivée/tentative de publication ; ce n’est ni `event_time`, ni l’heure de validité, ni une heure d’émission source.

- Juste avant chaque appel `produce()`, fournir le timestamp UTC courant en millisecondes.
- Le broker Compose ne remplace pas le comportement Kafka par défaut `CreateTime`; aucune modification Compose n’est prévue.
- Chaque tentative de retry reçoit un timestamp Kafka correspondant à cette tentative, mais conserve le même `event_id`.
- Flink lit ce timestamp comme métadonnée Kafka. Aucun champ d’ingestion n’est ajouté au schéma.

## 5. SQLite : concurrence, outbox et reprise

### Concurrence

- Un seul dispatcher est autorisé à publier depuis l’outbox.
- Protéger son exécution par un verrou de fichier réellement exclusif, détenu pendant toute la durée de vie du dispatcher. Sous Windows, ouvrir le fichier de verrou et acquérir un verrou exclusif non bloquant sur une plage d’octets avec `msvcrt.locking` ; garder le descripteur ouvert tant que le dispatcher tourne. L’existence du fichier ne constitue pas un verrou. Si un autre dispatcher détient déjà le verrou, le second doit refuser de démarrer. Le système libère le verrou à la fermeture du processus.
- Activer le mode journal SQLite WAL. Chaque connecteur/processus utilise sa propre connexion ; configurer `busy_timeout` via un paramètre d’environnement dédié afin que les écrivains concurrents attendent un délai contrôlé.
- Utiliser des transactions courtes et `BEGIN IMMEDIATE` pour les écritures afin de sérialiser les écrivains. Ne pas conserver une transaction ouverte pendant un appel réseau ou l’attente d’un accusé Kafka.
- Imposer une contrainte unique sur `event_id` et sur `(source, logical_event_id, version_fingerprint)`.
- Stocker la base sous `storage/data/`, chemin déjà ignoré par Git.

### Workflow exact

1. Le connecteur récupère, normalise et valide l’événement.
2. Dans une transaction, insérer l’enveloppe sérialisée avec le statut `PENDING`.
   - Si cette version existe déjà en statut `PENDING` ou `PUBLISHED`, ne pas la réinsérer.
3. Le dispatcher unique lit les entrées `PENDING` dans un ordre stable et envoie chaque enregistrement au producteur existant.
4. Attendre la confirmation de livraison Kafka.
5. **Après confirmation seulement**, mettre à jour transactionnellement le statut en `PUBLISHED` et conserver les métadonnées d’accusé de réception.
6. En cas d’échec, laisser la ligne `PENDING`, journaliser l’erreur et réessayer avec backoff.

Au redémarrage, le dispatcher reprend les lignes `PENDING`. Un crash après acceptation par Kafka mais avant l’écriture SQLite peut entraîner un renvoi ; le renvoi garde le même `event_id`. La livraison est **at-least-once**, pas exactement-une-fois. Les consommateurs aval doivent pouvoir dédupliquer par `event_id`.

Après publication, le corps sérialisé peut être supprimé uniquement si le registre de déduplication conserve durablement `source`, `logical_event_id`, `version_fingerprint` et `event_id`. Ne pas purger automatiquement ces identifiants dans la première version : le comportement de replay et des épisodes GDACS actifs doit être mieux mesuré. À l’échelle académique, conserver ces identifiants compacts est préférable à une déduplication qui perdrait silencieusement son historique.

## 6. Conception future de la branche Flink prévisionnelle

Le futur job consomme les événements de `data.raw` sans modifier le schéma. La branche prévisionnelle reste séparée de la branche des événements observés/notifications.

- **Watermark des événements observés :** calculé exclusivement dans la branche observée/notifications. Les prévisions ne participent pas à ce watermark.
- **Timestamp de la branche prévisionnelle :** utiliser le timestamp Kafka d’arrivée comme timestamp de flux. Garder `valid_time` comme champ de données pour les comparaisons ; ne pas l’utiliser comme timestamp Flink dans la conception initiale.
- **État prévisionnel :** état keyed borné par lieu/clé spatiale et heure de validité. Conserver la version reçue la plus récente de chaque créneau. En l’absence d’un timestamp d’émission vérifié, l’appeler « dernière version reçue », pas « dernier run du modèle ».
- **Lookup lors de l’arrivée d’une alerte :** interroger les prévisions conservées dont `valid_time` se trouve dans l’intervalle actif de l’alerte et dans l’horizon configuré.
- **Lookup lors de l’arrivée d’une prévision :** rechercher les alertes actives correspondantes et mettre à jour l’association dérivée.
- **Timers en temps de traitement :** les employer explicitement pour le nettoyage d’état et les recherches d’alertes :
  - supprimer une prévision après sa validité et la grâce configurée aux données tardives ; supprimer immédiatement une donnée déjà expirée ;
  - supprimer une alerte après sa fin active et la grâce configurée ;
  - exécuter un lookup immédiat à l’arrivée d’une alerte, puis des relookups selon une cadence configurable pendant la période pertinente ;
  - une arrivée de prévision déclenche aussi un lookup des alertes actives.
- Le timer programme le lookup ; le critère temporel reste fondé sur `valid_time` et l’intervalle actif de l’alerte.
- Borner l’horizon demandé et l’état conservé. Un horizon initial configurable, par exemple 48 heures, est à valider par mesure de ressources.

Les timestamps futurs des prévisions ne sont donc jamais utilisés pour faire avancer le watermark des événements observés.

## 7. Joins, géographie et confiance

### Trois opérations distinctes

1. **Join en temps événementiel :** opération Flink entre flux horodatés, avec watermarks. À réserver aux correspondances temporelles bornées entre événements d’occurrence, comme un séisme USGS et une heure d’occurrence GDACS fiable.
2. **Correspondance par intervalle :** prédicat temporel, pas nécessairement un opérateur Flink interval join. Exemple : `valid_time` d’une prévision inclus dans `[active_from, active_to]`.
3. **Lookup temporel par état :** état prévisionnel keyed interrogé à l’arrivée d’une alerte ; les prévisions ultérieures interrogent à leur tour les alertes actives. C’est la méthode retenue pour les prévisions futures.

### Géographie et seuils

Calculer une tuile géographique grossière, examiner les tuiles voisines pour ne pas manquer les frontières, puis confirmer par distance géodésique. Inclure les points exactement sur la limite et traiter les bbox qui traversent l’antiméridien.

Pour la mise en correspondance de séismes, **50 km et 30 minutes sont des bornes initiales de candidats**, pas des garanties des sources :

- comparer 50 km en tenant compte du fait que le point GDACS peut être un centroïde plutôt qu’un épicentre ;
- comparer 30 minutes à une heure d’occurrence/onset fiable, jamais à l’heure de publication d’une notification ;
- calibrer sur un échantillon vérifié : mesurer les écarts, inspecter les faux positifs et ajuster les paramètres ;
- conserver dans le résultat la méthode, la distance et l’écart temporel.

### Qualité de géométrie

- **Confiance spatiale élevée :** géométrie disponible et suffisamment précise, avec chevauchement/distance vérifiés.
- **Moyenne :** association ponctuelle plausible, mais géométrie GDACS approximative ; un centroïde plafonne la confiance à moyenne.
- **Faible / régionale :** seulement une bbox large ou un pays ; présenter comme contexte régional, pas comme chevauchement précis.
- **Aucune association spatiale :** coordonnées/géométrie absentes ou inutilisables. Conserver l’événement mais ne pas faire de join spatial. Une association non spatiale peut rester possible via un identifiant natif partagé et vérifié.

Une correspondance USGS-GDACS est une association de données, pas une preuve causale ou une confirmation indépendante : les sources peuvent partager des données sous-jacentes.

## 8. Fichiers et dépendances envisagés

### À créer

```text
ingestion/connectors/__init__.py
ingestion/connectors/usgs.py
ingestion/connectors/open_meteo.py
ingestion/connectors/gdacs.py
ingestion/connectors/runner.py
ingestion/http/__init__.py
ingestion/http/client.py
ingestion/deduplication/__init__.py
ingestion/deduplication/sqlite_outbox.py
ingestion/deduplication/dispatcher_lock.py
tests/test_usgs_connector.py
tests/test_open_meteo_connector.py
tests/test_gdacs_connector.py
tests/test_http_retry.py
tests/test_sqlite_outbox.py
tests/test_ingestion_integration.py
```

### À modifier

- [ingestion/config.py](../ingestion/config.py) : paramètres source et sélection explicite du flux USGS, par défaut `all_hour.geojson`.
- [ingestion/producers/sample_producer.py](../ingestion/producers/sample_producer.py) : timestamp Kafka optionnel, sans changer le comportement des appels actuels.
- [requirements.txt](../requirements.txt) : dépendance HTTP légère `requests`.
- [README.md](../README.md), [docs/architecture.md](architecture.md), [docs/data_dictionary.md](data_dictionary.md), [docs/testing.md](testing.md) : configuration, attribution, limites, schéma, timestamps, identités et tests.

Utiliser la bibliothèque standard pour SQLite, le backoff et le verrou de processus Windows. Python ne charge pas `.env` automatiquement ; documenter la configuration par variables d’environnement. Le fichier SQLite runtime est dans `storage/data/`, déjà ignoré.

Aucune modification prévue pour `ingestion/schemas/event.py`, `kafka/config/topics.conf`, les sept topics Kafka ou `docker-compose.yml`.

## 9. Checklist ordonnée et critères d’acceptation

1. **Vérifier le baseline**
   - Les 31 tests existants passent avant changement ; topics et schéma restent inchangés.
2. **Configuration et client HTTP**
   - Paramètres lus depuis l’environnement ; `all_hour.geojson` par défaut ; tests déterministes des timeouts, retries transitoires, 429/`Retry-After`, erreurs permanentes, JSON invalide et logs.
3. **Outbox SQLite et dispatcher unique**
   - SQLite utilise WAL, un `busy_timeout` configurable, des transactions courtes et `BEGIN IMMEDIATE` ; les contraintes uniques suppriment les versions répétées ; le verrou de fichier Windows est réellement exclusif et détenu durant toute la vie du dispatcher ; échec conservé en `PENDING` ; reprise après redémarrage ; seul l’accusé Kafka permet `PUBLISHED` ; suppression du corps publiée autorisée uniquement si les quatre identifiants requis sont conservés durablement.
4. **Timestamp Kafka du producteur**
   - Les appels existants conservent leur comportement ; les connecteurs transmettent un timestamp milliseconde explicite ; le timestamp retourné est proche de l’appel `produce()` ; schéma inchangé.
5. **Connecteur USGS**
   - Flux `all_hour` par défaut, sans filtre significatif implicite ; flux sélectionné journalisé ; répétitions supprimées ; révisions cataloguées comme nouvelles versions d’un même `logical_event_id`.
6. **Connecteur Open-Meteo**
   - Un événement par lieu/validité ; aucun timestamp d’émission inventé ; valeurs répétées supprimées et changements de valeurs versionnés, y compris pour des validités futures.
7. **Connecteur GDACS**
   - Identité événement/épisode et révisions versionnées ; répétitions supprimées ; dates actives et géométrie disponible conservées ; géométrie approximative ou absente clairement signalée.
8. **Tests d’intégration et de régression**
   - Tests de crash/retry, tuiles adjacentes, limites inclusives, coordonnées absentes, confiance de géométrie approximative et données tardives/désordonnées ; les 31 tests initiaux passent toujours.
9. **Documentation et smoke test après approbation**
   - Publication à faible volume vers `data.raw` inchangé ; timestamp Kafka et IDs stables vérifiés ; statut non autoritaire de GDACS documenté.
10. **Phase Flink ultérieure**
    - État prévisionnel borné et keyed ; timers en temps de traitement pour cleanup et lookups ; `valid_time` utilisé pour l’intervalle mais jamais pour avancer le watermark observé ; provenance et qualité du match visibles.

## 10. Restrictions d’usage et limites

- Open-Meteo : usage gratuit non commercial, limites publiées et attribution requise.
- USGS : flux GeoJSON destinés à l’usage programmatique temps réel ; flux choisi explicitement.
- GDACS : pas de limite numérique identifiée dans les conditions consultées ; polling prudent, attribution selon les ressources et avertissement clair sur son caractère indicatif.
- Cette plateforme universitaire est un outil d’analyse et de contexte, pas un système d’alerte opérationnel pour la sécurité des personnes.
