---
title: Guide de Suivi et Monitoring des Pipelines
nav_order: 23
---
# Guide de Suivi et Monitoring des Pipelines

**Statut d'exécution des pipelines séquentiels avec PipelineTrackingManager**

> **Version**: {{ site.version }} | **Lié** : [Guide d'Exécution]({{ '/fr/guides/execution/' | relative_url }}), [Guide WebSocket]({{ '/fr/guides/websocket/' | relative_url }})

---

## Aperçu

Ce guide couvre :

- `PipelineTrackingManager` — enregistre le statut de chaque exécution de `Pipeline`
- Les backends de stockage (mémoire, Redis, tout adaptateur de stockage)
- La consultation des statuts et le nettoyage
- La réaction aux événements, les mises à jour en direct et les métriques Prometheus

Les signatures complètes sont dans la [référence API Suivi]({{ '/fr/api/tracking/' | relative_url }}).

---

## 1. Démarrage Rapide

```python
from taskiq_flow import Pipeline, PipelineMiddleware, PipelineTrackingManager

tracking = PipelineTrackingManager().with_auto_storage(broker)

# Le middleware met à jour les statuts sur les workers
broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking))

pipeline = Pipeline(broker, load).call_next(process).with_tracking(tracking)

task = await pipeline.kiq(data)
await task.wait_result()

status = await tracking.get_status(pipeline.pipeline_id)
print(status.status)                 # PipelineStatus.COMPLETED
print(len(status.steps))             # étapes enregistrées
print(status.finished_at - status.started_at)
```

> Avec le suivi activé, `kiq()` crée l'enregistrement et donne à l'exécution un
> nouveau `pipeline_id` : lisez `pipeline.pipeline_id` juste après `kiq()`.

---

## 2. PipelineTrackingManager

### 2.1. Initialisation

```python
from taskiq_flow import PipelineTrackingManager
from taskiq_flow.tracking import InMemoryPipelineStorage, RedisPipelineStorage

# Option 1 : choisir le stockage selon le broker (recommandé)
tracking = PipelineTrackingManager().with_auto_storage(broker)

# Option 2 : stockage explicite
tracking = PipelineTrackingManager(InMemoryPipelineStorage())
tracking = PipelineTrackingManager(RedisPipelineStorage(redis_url="redis://localhost:6379"))
```

`with_auto_storage` utilise Redis pour les brokers Redis (URL lue sur le broker)
et la mémoire sinon ; passez `redis_url=` pour utiliser Redis avec RabbitMQ ou Kafka.

### 2.2. Durée de Vie

Les deux stockages expirent les enregistrements après `ttl_seconds` (défaut 3600) :

- Développement, tests, un seul processus → mémoire
- Plusieurs workers ou redémarrages → Redis (partagé, persistant)

---

## 3. Modèle de Statut

`get_status()` renvoie un `PipelineStatusInfo` (modèle Pydantic) :

| Champ | Type | Description |
|-------|------|-------------|
| `pipeline_id` | `str` | Id de l'exécution |
| `status` | `PipelineStatus` | `pending`, `running`, `completed`, `failed` |
| `total_steps` / `current_step` | `int` | Avancement |
| `created_at` / `started_at` / `finished_at` | `datetime` | Horodatages (UTC) |
| `result` | `Any` | Valeur finale |
| `error` | `str \| None` | Message d'erreur |
| `steps` | `list[StepStatusInfo]` | `step_index`, `task_name`, `task_id`, `status`, `started_at`, `finished_at`, `retries`, `error` |

Les durées ne sont pas stockées : calculez-les depuis les horodatages.

---

## 4. Consulter les Statuts

```python
from taskiq_flow.tracking.models import PipelineStatus

status = await tracking.get_status(pipeline_id)   # None si inconnu
recents = await tracking.list_recent(limit=10)      # exécutions les plus récentes

echecs = [s for s in recents if s.status == PipelineStatus.FAILED]
```

Il n'y a ni filtre côté stockage ni requête par date : filtrez la liste en
Python, ou interrogez Redis vous-même pour de gros volumes.

### Nettoyage

```python
supprimes = await tracking.cleanup(ttl_seconds=7 * 24 * 3600)  # plus vieux que 7 jours
```

---

## 5. Backends de Stockage

### 5.1. InMemoryPipelineStorage

```python
from taskiq_flow.tracking import InMemoryPipelineStorage

storage = InMemoryPipelineStorage(ttl_seconds=3600)
```

Rapide, sans configuration, non partagé entre processus, perdu au redémarrage.

### 5.2. RedisPipelineStorage

```python
from taskiq_flow.tracking import RedisPipelineStorage

storage = RedisPipelineStorage(redis_url="redis://localhost:6379", ttl_seconds=86400)
# ou partager un client existant
storage = RedisPipelineStorage(redis_client=redis_client)
```

Partagé par tous les workers, survit aux redémarrages, clés expirées après `ttl_seconds`.

### 5.3. Autres Backends

`PipelineTrackingManager` accepte aussi tout `BaseStorageAdapter` (mémoire, Redis,
SQLite — voir [API Stockage]({{ '/fr/api/storage/' | relative_url }})), ou votre
propre sous-classe de `PipelineStorage` (voir [Stockage personnalisé]({{ '/fr/api/tracking/' | relative_url }}#stockage-personnalisé)).

---

## 6. Mises à Jour en Direct par WebSocket

Le middleware émet des événements de hooks (`PipelineStartEvent`, `StepCompleteEvent`, …)
quand il a un `HookManager`. Relayez-les vers les clients WebSocket :

```python
from taskiq_flow import HookManager, PipelineMiddleware
from taskiq_flow.hooks import setup_websocket_bridge

hooks = HookManager()
broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking, hook_manager=hooks))
setup_websocket_bridge(hooks)

pipeline = Pipeline(broker, load).with_hooks(hooks).with_tracking(tracking)
```

Voir le [Guide WebSocket]({{ '/fr/guides/websocket/' | relative_url }}) pour l'endpoint FastAPI.

---

## 7. Métriques

Le suivi n'agrège pas de statistiques. Utilisez les métriques Prometheus :

```python
from fastapi import FastAPI
from taskiq_flow.metrics import MetricsMiddleware
from taskiq_flow.metrics.exporters.prometheus import get_metrics_endpoint

MetricsMiddleware(hooks)  # alimente les compteurs pipeline/étapes depuis les hooks

app = FastAPI()
app.get("/metrics")(get_metrics_endpoint())
```

Taux de succès, durées et nombre d'échecs deviennent des requêtes PromQL sur
`taskiq_flow_pipeline_executions_total`, `taskiq_flow_task_duration_seconds`, etc.

---

## 8. Réagir aux Événements

`PipelineTrackingManager` n'a pas d'API de listeners. Enregistrez des callbacks
sur le `HookManager` utilisé par le middleware :

```python
async def alert_on_failure(event):
    await send_alert(f"Pipeline {event.pipeline_id} en échec")

hooks.register("PipelineErrorEvent", alert_on_failure)
```

---

## 9. Exporter un Statut

```python
status = await tracking.get_status(pipeline_id)
payload = status.model_dump(mode="json")   # dict prêt pour une réponse d'API
```

Servez-le depuis votre propre endpoint ; l'[API de visualisation]({{ '/fr/guides/api/' | relative_url }})
sert la structure du DAG, pas le statut de suivi.

---

## 10. Bonnes Pratiques de Production

1. **Utilisez Redis** quand plusieurs workers exécutent des pipelines.
2. **Réglez `ttl_seconds`** sur la durée d'historique voulue (Redis expire les clés lui-même).
3. **Ajoutez `PipelineMiddleware(tracking_manager=...)` au broker des workers** : c'est là que les étapes s'exécutent.
4. **Planifiez `cleanup()`** pour le stockage mémoire dans les processus de longue durée.

---

## 11. Dépannage

| Symptôme | Cause probable | Correctif |
|----------|----------------|-----------|
| `get_status()` renvoie `None` | Mauvais id (un nouveau à chaque `kiq()`), ou suivi non activé | Lire `pipeline.pipeline_id` après `kiq()` ; appeler `with_tracking(tracking)` |
| Statut bloqué sur `pending` | Pas de `PipelineMiddleware` sur les workers | `broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking))` |
| Statut différent selon le worker | Stockage en mémoire | Utiliser `RedisPipelineStorage` |

---

## 12. Résumé

| Besoin | API |
|--------|-----|
| Créer | `PipelineTrackingManager().with_auto_storage(broker)` |
| Activer | `pipeline.with_tracking(tracking)` + `PipelineMiddleware(tracking_manager=tracking)` |
| Consulter | `get_status(id)`, `list_recent(limit)` |
| Nettoyer | `cleanup(ttl_seconds)` |
| Direct / alertes | `HookManager` + `setup_websocket_bridge` / `register` |
| Métriques | `MetricsMiddleware` + `get_metrics_endpoint` |

---

## Prochaines Étapes

- **[Guide WebSocket]({{ '/fr/guides/websocket/' | relative_url }})** — Diffuser les événements aux clients
- **[API Suivi]({{ '/fr/api/tracking/' | relative_url }})** — Référence complète
- **[Guide d'Exécution]({{ '/fr/guides/execution/' | relative_url }})** — Modes d'erreur et timeouts
