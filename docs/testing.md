# Tests

## Automatiques (sans Docker)

```powershell
pytest
```

`test_roundtrip_mock.py` utilise un faux broker en mémoire. Il ne remplace pas le test réel ci-dessous.

## Test manuel de bout en bout

```powershell
docker compose up -d
docker compose logs -f kafka-init     # attendre "All topics are ready."
python -m ingestion.producers.sample_producer --count 3 --malformed
python -m ingestion.consumers.raw_consumer --group e2e-1 --idle-timeout 15
```

Attendu : 3 `Delivered event_id=...`, 1 `Delivered one malformed message`, puis côté consommateur 3 événements avec les mêmes `event_id` et un `WARNING Skipped malformed message`. Le consommateur s'arrête seul. (Des messages de tests précédents peuvent aussi apparaître.)

### Persistance

```powershell
docker compose down
docker compose up -d
docker compose logs -f kafka-init
python -m ingestion.consumers.raw_consumer --group e2e-2 --idle-timeout 15
```

Attendu : les mêmes messages sont toujours là.

## Liste de validation (à cocher sur chacun des 3 PC)

- [ ] `pytest` : 31 tests réussis avec Python 3.11
- [ ] `kafka` est `healthy`
- [ ] `kafka-init` : `Exited (0)` et `All topics are ready.`
- [ ] 7 topics, 3 partitions, réplication 1
- [ ] `docker compose run --rm kafka-init` réussit une 2e fois
- [ ] Le producteur confirme la livraison
- [ ] Le consommateur affiche les événements et ignore le message invalide
- [ ] Les messages survivent à `docker compose down` puis `up -d`
- [ ] La mémoire de `kafka` reste sous 1 Go (`docker stats --no-stream`)
- [ ] `git status` ne montre pas `.env`
