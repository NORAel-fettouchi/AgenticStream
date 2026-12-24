# Collaboration Git

| Branche | Rôle |
|---|---|
| `main` | Version stable |
| `develop` | Intégration |
| `feature/phase-1-kafka` | Infrastructure initiale |
| `feature/ingestion` | Membre 1 |
| `feature/streaming` | Membre 2 |
| `feature/agents` | Membre 3 |

## Initialisation (une seule personne, une seule fois)

Créer un dépôt GitHub **vide**, ajouter les deux autres membres (Settings → Collaborators), puis, depuis le dossier du projet :

```powershell
git init -b main
git add README.md .gitignore .gitattributes
git commit -m "chore: initialize repository"
git remote add origin https://github.com/<compte>/AgenticStream.git
git push -u origin main
git switch -c develop
git push -u origin develop
git switch -c feature/phase-1-kafka
git add .
git status                 # vérifier : pas de .env, pas de .venv
git commit -m "feat: add Kafka KRaft infrastructure (phase 1)"
git push -u origin feature/phase-1-kafka
```

Ouvrir ensuite la Pull Request vers `develop`. Quand elle est validée et testée, ouvrir une PR `develop` → `main`.

Recommandé : protéger `main` et `develop` (Settings → Branches : PR obligatoire).

## Cloner

```powershell
git clone https://github.com/<compte>/AgenticStream.git
cd AgenticStream
git switch develop
```

## Créer sa branche (après la fusion de la Phase 1)

```powershell
git switch develop
git pull origin develop
git switch -c feature/ingestion      # ou feature/streaming, feature/agents
git push -u origin feature/ingestion
```

## Commit et push

```powershell
git status
git diff
git add <fichiers>
git commit -m "feat(ingestion): add GitHub producer"
git push
```

## Ouvrir une Pull Request

Sur GitHub : **Pull requests → New pull request**, `base: develop`, `compare: feature/...`. Décrire le changement et comment le tester ; un autre membre relit avant la fusion.

## Se synchroniser avec develop

```powershell
git switch feature/ingestion
git fetch origin
git merge origin/develop
pytest
git push
```

En cas de conflit : `git status`, corriger les fichiers (marqueurs `<<<<<<<`, `=======`, `>>>>>>>`), puis `git add <fichier>` et `git commit`. Pour annuler : `git merge --abort`.

## Éviter les conflits

- Se synchroniser chaque jour et faire de petites PR.
- Chacun travaille surtout dans ses dossiers (`ingestion/`, `streaming/`, `agents/`).
- Prévenir l'équipe avant de modifier `docker-compose.yml`, `requirements.txt`, le schéma d'événement ou `topics.conf`.
- Ne pas faire de `git push --force` sur une branche partagée.

## Secrets

Ne jamais commiter `.env`, mots de passe ou clés d'API. Si une clé a été poussée, la **révoquer immédiatement** : supprimer le fichier ne suffit pas, l'historique la conserve.
