# Dictionnaire de données

Événement commun, encodé en JSON UTF-8. Code : `ingestion/schemas/event.py`.

| Champ | Type | Obligatoire | Description |
|---|---|---|---|
| `event_id` | string non vide | oui | Identifiant unique (UUID recommandé) |
| `source` | string non vide | oui | API d'origine, ex. `github` |
| `event_type` | string non vide | oui | ex. `issue_opened` |
| `event_time` | string ISO 8601 avec fuseau | oui | Moment de l'événement (UTC, `Z` recommandé) |
| `payload` | objet JSON | oui | Données propres à la source |
| `repository` | string non vide | non | Dépôt concerné (sources logicielles) |

Tout autre champ au premier niveau est refusé : les données spécifiques vont dans `payload`.

```json
{
  "event_id": "test-001",
  "source": "github",
  "event_type": "issue_opened",
  "repository": "owner/project",
  "event_time": "2026-12-24T18:00:00Z",
  "payload": {"title": "Test issue"}
}
```

**Clé Kafka :** `repository`, sinon `source`. Les messages de même clé vont dans la même partition et restent ordonnés.

## Topics (3 partitions, réplication 1)

| Topic | Contenu |
|---|---|
| `data.raw` | Événements originaux |
| `data.cleaned` | Événements validés et normalisés |
| `data.features` | Caractéristiques et agrégats glissants |
| `events.detected` | Anomalies à examiner |
| `agents.requests` | Tâches d'investigation |
| `agents.results` | Résultats des agents |
| `decisions` | Recommandations, confiance, justification |

Seul `data.raw` a un schéma défini en Phase 1.
