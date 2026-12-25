# Phase 3.2 — Runtime PyFlink isolé

## Objectif et périmètre

Cette étape prépare un environnement Docker autonome pour vérifier PyFlink sans
ajouter ses dépendances à l'environnement `.venv` de l'ingestion. Elle lance
un job DataStream local qui transforme une petite collection et affiche le
résultat.

Ce runtime ne se connecte pas à Kafka, ne lance pas de cluster Flink
JobManager/TaskManager, ne lit ni n'écrit dans un topic, et n'est pas intégré
à Docker Compose. Aucun connecteur, schéma, topic ou volume Kafka n'est
modifié.

## Versions vérifiées et choix techniques

| Composant | Version retenue | Vérification |
|---|---:|---|
| Python | `3.11` (`python:3.11-slim-bookworm`) | PyPI marque `apache-flink==2.3.1` compatible avec Python 3.11. |
| PyFlink | `apache-flink==2.3.1` | Même version que le runtime Flink; installée uniquement pendant le build Docker. |
| Flink | `2.3.1`, Scala `2.12` | Distribution officielle `flink-2.3.1-bin-scala_2.12.tgz`. |
| Java | OpenJDK `17` | Flink 2.x recommande Java 17; utilisé par la distribution téléchargée. |
| Connecteur Kafka | `5.1.0-2.3` | Version du connecteur Flink pour la branche Flink 2.3. |
| JAR PyFlink Kafka | `flink-sql-connector-kafka-5.1.0-2.3.jar` | JAR exact indiqué par la documentation Flink 2.3 pour utiliser Kafka dans PyFlink. |

Flink 2.4.0 est plus récent, mais la documentation consultée ne propose pas
encore de connecteur Kafka pour cette version. Le couple 2.3.1 / 5.1.0-2.3
est donc retenu pour ce runtime de test. La documentation Flink indique que
les clients Kafka modernes sont compatibles avec les brokers à partir de
Kafka 2.1; cela rend le broker du projet plausible, mais ne constitue pas un
test d'intégration Flink ↔ Kafka 4.3.1.

Le Dockerfile part de `python:3.11-slim-bookworm` pour garantir Python 3.11,
puis télécharge la distribution Flink officielle et installe Java 17. Ce
choix évite de dépendre de la version de Python éventuellement présente dans
l'image Flink. La distribution PyFlink et ses dépendances transitives sont
installées dans l'image Docker, jamais dans l'environnement `.venv` local.
Le connecteur est téléchargé dans `$FLINK_HOME/lib` et le smoke job vérifie
la présence du JAR et de la classe `KafkaSource`.

Le premier build est lourd : il télécharge la distribution Flink officielle,
Java et les dépendances PyFlink. Docker met les couches en cache pour les
constructions suivantes. Aucun service Kafka n'est requis pour ce test.

## Fichiers créés

- [`streaming/runtime/Dockerfile`](../streaming/runtime/Dockerfile) : construit
  l'image avec Python 3.11, Java 17, Flink 2.3.1, PyFlink 2.3.1 et le JAR Kafka
  5.1.0-2.3.
- [`streaming/runtime/smoke_job.py`](../streaming/runtime/smoke_job.py) :
  vérifie la version PyFlink et la classe Kafka du JAR, exécute un DataStream
  local puis vérifie le résultat.
- Ce document : versions, instructions et résultats de validation.

## Construire et exécuter sous PowerShell

Depuis la racine du dépôt :

```powershell
docker build --pull -t agenticstream-pyflink-runtime:2.3.1 .\streaming\runtime
```

Le build doit terminer avec le statut `Successfully tagged
agenticstream-pyflink-runtime:2.3.1` (ou l'équivalent BuildKit `naming to
docker.io/library/...`).

Exécuter le job minimal :

```powershell
docker run --rm agenticstream-pyflink-runtime:2.3.1
```

Résultat attendu :

```text
PYFLINK_RUNTIME_OK pyflink=2.3.1 flink=2.3.1 kafka_connector=flink-sql-connector-kafka-5.1.0-2.3.jar result=[2, 4, 6]
```

Le code de sortie doit être zéro. Une erreur de version, de JAR, de classe
Kafka ou de résultat fait échouer le conteneur.

Vérifications supplémentaires optionnelles, toujours confinées au conteneur :

```powershell
docker run --rm --entrypoint python agenticstream-pyflink-runtime:2.3.1 --version
docker run --rm --entrypoint python agenticstream-pyflink-runtime:2.3.1 -m pip check
docker run --rm --entrypoint flink agenticstream-pyflink-runtime:2.3.1 --version
```

Elles doivent afficher Python 3.11, `No broken requirements found`, et Flink
2.3.1 respectivement. Aucune commande n'active ou ne modifie `.venv`.

## Résultats de validation

Résultats du build Docker et du smoke job exécutés pour cette livraison :

- Build : à compléter après la fin du premier téléchargement/build.
- Job PyFlink : à compléter après exécution de l'image.
- `pip check` dans l'image : à compléter après le build.
- Aucun test Kafka réel n'est revendiqué.

## Limitations et prochaine étape

- Le smoke job exécute un Flink local, mono-processus, à faible parallélisme.
  Il ne valide pas le déploiement d'un cluster ni les watermarks, checkpoints,
  offsets ou sinks transactionnels.
- Le JAR Kafka est contrôlé par sa présence et la classe `KafkaSource` qu'il
  contient. Aucun appel à un broker n'est fait.
- Le premier téléchargement de l'archive Flink et les dépendances PyFlink
  peuvent demander du temps, du réseau et de l'espace disque.
- L'interopérabilité avec le broker Compose `apache/kafka:4.3.1` doit être
  vérifiée dans une étape ultérieure, après approbation de la configuration
  Flink correspondante. Ce travail n'a pas modifié `docker-compose.yml` ni le
  volume persistant Kafka.

Prochaine étape proposée : après validation de ce runtime isolé, préparer un
job source Kafka de test avec un broker de développement et vérifier les
offsets et checkpoints, puis seulement proposer les services Flink Compose.

## Références vérifiées

- [Documentation Flink 2.3 — connecteur Kafka](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/)
- [Documentation Flink 2.3 — compatibilité Java](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/java_compatibility/)
- [Documentation Flink 2.3 — image Docker officielle](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/)
- [PyFlink 2.3.1 sur PyPI](https://pypi.org/project/apache-flink/2.3.1/)
- [Artefacts Kafka Connector sur Maven Central](https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/)
