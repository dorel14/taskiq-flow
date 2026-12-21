---
permalink: /fr/api/tracking/
title: 'Référence API: Suivi & Monitoring'
nav_order: 33
color_scheme: dark
---
# Référence API: Suivi & Monitoring

**PipelineTrackingManager, backends de stockage, et modèles de statut**

> **Version** : {{ site.version }} | **Module** : `taskiq_flow.tracking`, `taskiq_flow.tracking.models`

---

## PipelineTrackingManager

Enregistre et restitue le statut d'exécution des `Pipeline` séquentiels.

```python
from taskiq_flow import PipelineTrackingManager
from taskiq_flow.tracking import InMemoryPipelineStorage

tracking = PipelineTrackingManager(InMemoryPipelineStorage())
# ou choisir le stockage selon le type de broker
tracking = PipelineTrackingManager().with_auto_storage(broker)
```

**Constructeur** : `PipelineTrackingManager(storage=None)`. `storage` est un `PipelineStorage`
ou n'importe quel `BaseStorageAdapter` (voir [Stockage]({{ '/fr/api/storage/' | relative_url }})).

**Choix du stockage** (`with_auto_storage(broker, redis_url=None, ttl_seconds=3600)`) :

| Broker | Stockage choisi |
|--------|-----------------|
| Broker Redis | `RedisPipelineStorage` (URL lue sur le broker si non fournie) |
| RabbitMQ / Kafka | `RedisPipelineStorage` si `redis_url` est fourni, sinon mémoire |
| Autre (`InMemoryBroker`, …) | `InMemoryPipelineStorage` |

---

## Brancher le suivi sur un Pipeline

Il faut deux choses : le pipeline crée l'enregistrement, et le `PipelineMiddleware`
le met à jour à chaque étape.

```python
from taskiq_flow import Pipeline, PipelineMiddleware

broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking))

pipeline = Pipeline(broker, first_task).call_next(second_task)
pipeline.with_tracking(tracking)  # ou with_tracking(manager=tracking)

task = await pipeline.kiq(data)
status = await tracking.get_status(pipeline.pipeline_id)
```

---

## Méthodes

### Consultation

```python
status = await tracking.get_status(pipeline_id)        # PipelineStatusInfo | None
recent = await tracking.list_recent(limit=10)          # list[PipelineStatusInfo]
```

### Enregistrement (appelé par `PipelineMiddleware`, rarement à la main)

```python
await tracking.initiate(pipeline_id, total_steps)
await tracking.mark_pipeline_started(pipeline_id)
await tracking.mark_step_started(pipeline_id, step_index, task_id, task_name)
await tracking.mark_step_completed(pipeline_id, step_index)
await tracking.mark_step_failed(pipeline_id, step_index, error)
await tracking.mark_pipeline_completed(pipeline_id, result)
await tracking.mark_pipeline_failed(pipeline_id, error)
```

### Maintenance

```python
removed = await tracking.cleanup(ttl_seconds=3600)  # nombre d'enregistrements supprimés
```

### Réagir aux événements

Le manager n'a pas d'API de listeners. Pour réagir aux événements, enregistrez
des callbacks sur un `HookManager` (voir [WebSocket]({{ '/fr/api/websocket/' | relative_url }})) :

```python
from taskiq_flow.hooks import HookManager

hooks = HookManager()

async def on_failed(event):
    await send_alert(event.pipeline_id)

hooks.register("PipelineErrorEvent", on_failed)  # ou EventType.PIPELINE_ERROR
broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking, hook_manager=hooks))
```

---

## Backends de stockage

### InMemoryPipelineStorage

```python
from taskiq_flow.tracking import InMemoryPipelineStorage

storage = InMemoryPipelineStorage(ttl_seconds=3600)
```

- Aucune configuration, pas d'I/O
- **Non partagé entre workers**, perdu au redémarrage
- Les enregistrements plus vieux que `ttl_seconds` sont purgés
- Pour le développement, les tests, un seul processus

### RedisPipelineStorage

```python
from taskiq_flow.tracking import RedisPipelineStorage

storage = RedisPipelineStorage(redis_url="redis://localhost:6379", ttl_seconds=3600)
# ou réutiliser un client existant
storage = RedisPipelineStorage(redis_client=my_redis_client)
```

| Paramètre | Type | Défaut | Description |
|-----------|------|--------|-------------|
| `redis_url` | `str` | `"redis://localhost:6379"` | Utilisé si aucun client n'est fourni |
| `ttl_seconds` | `int` | `3600` | Expiration des clés |
| `redis_client` | `Redis \| None` | `None` | Client partagé (voir [Cache]({{ '/fr/api/cache/' | relative_url }})) |

Partagé entre workers et persistant : à utiliser en production.

---

## Modèles de données

### PipelineStatusInfo

Renvoyé par `get_status()` et `list_recent()` (modèle Pydantic).

| Attribut | Type | Description |
|----------|------|-------------|
| `pipeline_id` | `str` | Identifiant unique |
| `status` | `PipelineStatus` | `pending`, `running`, `completed`, `failed` |
| `total_steps` | `int` | Nombre d'étapes attendues |
| `current_step` | `int` | Index de l'étape en cours |
| `created_at` | `datetime` | Création de l'enregistrement (UTC) |
| `started_at` | `datetime \| None` | Premier démarrage |
| `finished_at` | `datetime \| None` | Fin |
| `result` | `Any` | Valeur finale si terminé |
| `error` | `str \| None` | Message d'erreur si échec |
| `steps` | `list[StepStatusInfo]` | Statut par étape |

### StepStatusInfo

| Attribut | Type | Description |
|----------|------|-------------|
| `step_index` | `int` | Position (à partir de 0) |
| `task_name` | `str` | Nom de la tâche |
| `task_id` | `str` | Id de tâche TaskIQ |
| `status` | `StepStatus` | `pending`, `running`, `completed`, `failed` |
| `started_at` / `finished_at` | `datetime \| None` | Horodatages |
| `retries` | `int` | Tentatives |
| `error` | `str \| None` | Message d'erreur |

```python
from taskiq_flow.tracking.models import PipelineStatus, PipelineStatusInfo

if status and status.status is PipelineStatus.FAILED:
    print(status.error)
```

---

## Stockage personnalisé

Héritez de `PipelineStorage` et implémentez ses méthodes async :

```python
from taskiq_flow.tracking import PipelineStorage
from taskiq_flow.tracking.models import PipelineStatusInfo

class PostgresStorage(PipelineStorage):
    async def create_pipeline(self, pipeline_id: str, total_steps: int) -> None: ...
    async def start_pipeline(self, pipeline_id: str) -> None: ...
    async def complete_pipeline(self, pipeline_id: str, result) -> None: ...
    async def fail_pipeline(self, pipeline_id: str, error: str) -> None: ...
    async def start_step(self, pipeline_id, step_index, task_id, task_name) -> None: ...
    async def complete_step(self, pipeline_id: str, step_index: int) -> None: ...
    async def fail_step(self, pipeline_id: str, step_index: int, error: str) -> None: ...
    async def get_pipeline_status(self, pipeline_id: str) -> PipelineStatusInfo | None: ...
    async def list_pipelines(self, limit: int = 10) -> list[PipelineStatusInfo]: ...
    async def cleanup_old(self, ttl_seconds: int = 3600) -> int: ...

tracking = PipelineTrackingManager(PostgresStorage())
```

Un `BaseStorageAdapter` générique (mémoire, Redis, SQLite) est aussi accepté et adapté automatiquement.

---

## Dépannage

| Problème | Cause probable | Correctif |
|----------|----------------|-----------|
| `get_status()` renvoie `None` | Pas de `PipelineMiddleware` sur le broker | `broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking))` |
| Statut bloqué sur `pending` | Middleware absent du broker des workers | Ajouter le middleware côté workers |
| Statuts non partagés entre workers | Stockage en mémoire | Utiliser `RedisPipelineStorage` |

---

*Combiner avec [WebSocket]({{ '/fr/api/websocket/' | relative_url }}) pour streaming temps réel. Voir [Guide de Suivi]({{ '/fr/guides/tracking/' | relative_url }}) pour patterns d'utilisation.*
