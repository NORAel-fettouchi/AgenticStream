# Phase 5 — Multi-Agent Intelligence : Architecture

## 1. Objectif

Construire un système d'au moins 4 agents IA collaboratifs qui investiguent les événements et anomalies détectés par le pipeline (Phases 1-4), en réutilisant Kafka, SQLite et les composants existants.

## 2. Agents

1. **ObserverAgent** — surveille les flux (Kafka data.raw, data.features, events.detected) et déclenche des investigations sur anomalies.
2. **InvestigatorAgent** — agent dynamique capable de choisir et appeler des outils (USGS/GDACS/corrélations/ML) pour investiguer une anomalie.
3. **AnalyticsAgent** — agrège les résultats, calcule un score de confiance et une explication.
4. **CriticAgent** — valide la décision, impose validation humaine si confiance faible.

## 3. Interactions

- Observer → Investigator: requête d'investigation (agents.requests).
- Investigator → Analytics: résultats outils.
- Analytics → Critic: décision candidate.
- Critic → agents.results/decisions: décision finale ou demande validation humaine.

## 4. Outils

- get_usgs_event, get_gdacs_event, get_correlation, get_prediction, get_nearby_events, get_feature_vector. Tous basés sur HistoricalStore.

## 5. Mémoire persistante

Table `investigations` (SQLite) : investigation_id, trigger_event, agent, tool_calls (JSON), result, confidence, decision, requires_human, created_at.

## 6. Flux de données

Kafka events.detected → Observer → Investigator (outils SQLite) → Analytics → Critic → decisions topic + SQLite.

## 7. Décisions

- Score de confiance [0,1].
- Explication textuelle.
- requires_human = confidence < 0.6.

## 8. Traçabilité

Tous les messages Kafka incluent trace_id. Table tool_calls audit.

## 9. Sous-phases

- 5.1 Agent framework + communication (Kafka agents.requests/results).
- 5.2 Outils et mémoire SQLite.
- 5.3 Investigator dynamique + Analytics.
- 5.4 Critic + validation humaine.
- 5.5 Intégration + docs + tests.

## 10. Tests

- Unitaires par agent.
- Intégration Kafka réelle (optionnelle).
- End-to-end investigation.

## 11. Critères de validation

- ≥4 agents distincts.
- Collaboration démontrée.
- Décisions tracées avec confiance + explication.
- Validation humaine pour faible confiance.
- Pas de framework lourd ajouté.
