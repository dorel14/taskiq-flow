---
title: Guide des Retentatives et de la Gestion d'Erreurs
nav_order: 26
---
# Guide des Retentatives et de la Gestion d'Erreurs

**Retentatives par tâche avec backoff exponentiel, et modes d'erreur du pipeline**

> **Version** : {{ site.version }} | **Lié** : [Guide d'Exécution]({{ '/fr/guides/execution/' | relative_url }}), [Guide d'Ordonnancement]({{ '/fr/guides/scheduling/' | relative_url }})

---

## Aperçu

Taskiq-Flow relance les tâches en échec dans le moteur d'exécution utilisé par
`DataflowPipeline`. Les retentatives se déclarent **par tâche** avec le
décorateur `@pipeline_task` ; le pipeline décide ensuite de la suite lorsqu'une
tâche a épuisé ses retentatives (arrêt, poursuite ou saut).

Ce guide couvre :

- Quand une retentative a du sens
- Les paramètres de retry par tâche et les délais qui en résultent
- Les modes d'erreur du pipeline (`fail_fast`, `continue_on_error`, `skip_failed`)
- Les retentatives au niveau du broker, fournies par taskiq
- Les bonnes pratiques et pièges courants

> **Périmètre** : les retentatives décrites ici s'appliquent à l'exécution de
> `DataflowPipeline`. `PipelineRetryMiddleware` est **expérimental** et n'est pas
> branché sur l'exécution (il émet un `ExperimentalFeatureWarning`) : ne vous
> appuyez pas dessus.

---

## 1. Quand Relancer

**Bons candidats** :

- Timeouts réseau (API externe indisponible)
- Erreurs de connexion à la base de données (transitoires)
- Limites de débit atteintes
- Épuisement temporaire de ressources

**Ne PAS relancer** :

- Erreurs de validation (une mauvaise entrée ne se corrige pas seule)
- Erreurs de programmation (bug dans le code)
- Données manquantes (elles ne réapparaîtront pas)
- Échecs permanents (404 Not Found, 401 Unauthorized)

---

## 2. Retry au Niveau Tâche

Déclarez les retentatives sur la tâche avec `@pipeline_task` :

```python
from taskiq_flow import pipeline_task


@broker.task
@pipeline_task(
    output="payload",
    retries=3,           # Tentatives en plus de la première (défaut : 0)
    retry_delay=5.0,     # Délai avant la première retentative, en secondes (défaut : 1.0)
    retry_backoff=2.0,   # Multiplicateur du délai à chaque tentative (défaut : 2.0)
    retry_jitter=True,   # Variation aléatoire de ±10 % de chaque délai (défaut : True)
    max_retry_time=60,   # Budget de retry en secondes ; 0 le désactive (défaut : 300)
)
async def fetch_payload(url: str) -> dict:
    return await call_external_api(url)
```

Le délai avant la retentative *n* (à partir de 0) vaut :

```
délai = min(retry_delay * retry_backoff ** n, 60)   # puis ±10 % si retry_jitter
```

**Séquence** pour l'exemple ci-dessus (sans jitter) :

| Tentative | Délai avant | Attente cumulée |
|-----------|-------------|-----------------|
| 1 (initiale) | 0 s | 0 s |
| 2 (retry 1) | 5 s | 5 s |
| 3 (retry 2) | 10 s | 15 s |
| 4 (retry 3) | 20 s | 35 s |

À noter :

- Une attente ne dépasse jamais **60 secondes**, quel que soit le backoff.
- `max_retry_time` est un budget pour toute la séquence : si la prochaine
  attente le dépasse, le moteur abandonne et la tâche échoue.
- Chaque tentative est journalisée : les retentatives sont visibles dans les logs.

---

## 3. Après la Dernière Retentative

Quand une tâche a épuisé ses retentatives, le mode d'erreur du pipeline décide
de la suite. Il se règle avec `with_options()` :

```python
from taskiq_flow import DataflowPipeline

pipeline = DataflowPipeline.from_tasks(broker, [fetch_payload, transform, store])

# Défaut : arrêt à la première tâche en échec définitif
pipeline.with_options(fail_fast=True)

# Continuer les tâches qui ne dépendent pas de la tâche en échec
pipeline.with_options(fail_fast=False, continue_on_error=True)

# Marquer les tâches en échec comme sautées et terminer sans lever d'erreur
pipeline.with_options(fail_fast=False, skip_failed=True)
```

| Mode | Comportement après un échec définitif |
|------|---------------------------------------|
| `fail_fast` (défaut) | Le pipeline s'arrête et l'erreur est levée |
| `continue_on_error` | Les tâches indépendantes continuent ; celles qui dépendent de la tâche en échec ne s'exécutent pas |
| `skip_failed` | Les tâches en échec sont marquées comme sautées ; le pipeline ne lève pas d'erreur |

`fail_fast` est prioritaire : passez `fail_fast=False` pour choisir un autre mode.

### Arrêter un pipeline volontairement

Levez `AbortPipeline` depuis une tâche pour arrêter tout le pipeline
immédiatement, sans retentative. Les résultats des tâches déjà terminées dans
la même vague sont conservés :

```python
from taskiq_flow import AbortPipeline  # arguments nommés uniquement


@broker.task
@pipeline_task(output="checked")
async def check(data: dict) -> dict:
    if not data:
        raise AbortPipeline(reason="entrée vide")
    return data
```

---

## 4. Retentatives au Niveau du Broker (taskiq)

Les retentatives au niveau du broker, pour les tâches envoyées hors pipeline,
sont une fonctionnalité de taskiq et non de Taskiq-Flow. Consultez la
documentation de taskiq pour son middleware de retry et ses labels de tâche.
Évitez de les combiner avec `@pipeline_task(retries=...)` sur une même tâche :
les deux boucles de retry se multiplieraient.

---

## 5. Bonnes Pratiques

- **Bornez les retentatives** : quelques tentatives (2 à 5) couvrent la plupart
  des échecs transitoires.
- **Gardez le backoff** : `retry_backoff=2.0` espace les tentatives ; un délai
  constant (`retry_backoff=1.0`) peut surcharger un service déjà en difficulté.
- **Gardez le jitter** : il évite les tempêtes de retentatives synchronisées
  quand beaucoup de tâches échouent ensemble. Désactivez-le
  (`retry_jitter=False`) seulement si vous avez besoin de délais exacts.
- **Fixez un budget** : utilisez `max_retry_time` pour qu'une tâche ne relance
  jamais plus longtemps que l'appelant n'est prêt à attendre.
- **Rendez les tâches idempotentes** : une retentative réexécute toute la tâche
  avec les mêmes entrées.
- **Séparez erreurs transitoires et permanentes** : traitez les erreurs
  permanentes dans la tâche (retour d'une valeur ou `AbortPipeline`) au lieu de
  les laisser être relancées.

---

## 6. Pièges Courants

| Piège | Conséquence | Solution |
|-------|-------------|----------|
| Relancer des erreurs de validation | Ressources gaspillées | Traiter les erreurs permanentes dans la tâche |
| Pas de backoff (`retry_backoff=1.0`, délai court) | Service submergé | Utiliser un backoff exponentiel |
| `max_retry_time` plus court que les délais | Retentatives arrêtées trop tôt | Comparer la séquence de délais au budget |
| Retentatives sur des tâches non idempotentes | Effets de bord dupliqués | Rendre les tâches idempotentes ou limiter les retries |
| Retries du broker plus retries de `pipeline_task` | Tentatives multipliées | Une seule couche de retry par tâche |

---

## 7. Résumé

| Réglage | Où | Défaut |
|---------|----|--------|
| Nombre de retentatives | `@pipeline_task(retries=N)` | `0` |
| Premier délai | `@pipeline_task(retry_delay=...)` | `1.0` s |
| Multiplicateur de backoff | `@pipeline_task(retry_backoff=...)` | `2.0` |
| Jitter (±10 %) | `@pipeline_task(retry_jitter=...)` | `True` |
| Budget de retry | `@pipeline_task(max_retry_time=...)` | `300` s |
| Attente maximale unitaire | Moteur | `60` s |
| Mode d'erreur | `pipeline.with_options(fail_fast=..., continue_on_error=..., skip_failed=...)` | `fail_fast` |

---

## Prochaines Étapes

- **[Guide de Performance]({{ '/fr/guides/performance/' | relative_url }})** — Optimiser l'exécution des tâches et l'usage des ressources
- **[Guide d'Ordonnancement]({{ '/fr/guides/scheduling/' | relative_url }})** — Exécuter des pipelines selon un calendrier
- **[Guide de Suivi]({{ '/fr/guides/tracking/' | relative_url }})** — Suivre l'état des pipelines et des étapes
