---
permalink: /fr/api/websocket/
title: 'Référence API: Intégration WebSocket'
nav_order: 34
color_scheme: dark
---
# Référence API: Intégration WebSocket

**HookManager, pont WebSocket, et transport d'événements temps réel via FastAPI**

> **Version** : {{ site.version }} | **Module** : `taskiq_flow.hooks`, `taskiq_flow.integration.websocket`

---

## HookManager

Bus d'événements central : `PipelineMiddleware` et `Pipeline.kiq()` lui envoient
les événements, il appelle vos callbacks et les relaie aux transports (pont WebSocket).

```python
from taskiq_flow import PipelineMiddleware
from taskiq_flow.hooks import HookManager

hook_manager = HookManager()
broker.add_middlewares(PipelineMiddleware(hook_manager=hook_manager))
pipeline = Pipeline(broker, first_task).with_hooks(hook_manager)
```

**Événements émis** : `PipelineStartEvent`, `StepStartEvent`, `StepCompleteEvent`,
`StepErrorEvent`, `StepRetryEvent`, `PipelineCompleteEvent`, `PipelineErrorEvent`.

### Enregistrer des Callbacks

```python
async def on_step_complete(event):
    print(f"{event.task_name} terminée en {event.duration:.2f}s")

hook_manager.register("StepCompleteEvent", on_step_complete)

# Filtre optionnel, appliqué à ce seul callback
hook_manager.register(
    "PipelineErrorEvent",
    alert,
    filter_fn=lambda e: e.pipeline_id.startswith("billing-"),
)
```

`register(event_type, callback, filter_fn=None)` accepte des callables sync ou async.
`event_type` est le nom de la classe d'événement (ou `EventType.STEP_COMPLETE`, …).

---

## Types d'Événements

Tous les événements dérivent de `PipelineEvent` (Pydantic) et partagent
`pipeline_id: str`, `timestamp: datetime` (UTC) et `event_type: EventType`.

| Événement | Champs supplémentaires |
|-----------|------------------------|
| `PipelineStartEvent` | `task_count` |
| `StepStartEvent` | `step_index`, `task_name`, `task_id`, `attempt` |
| `StepCompleteEvent` | `step_index`, `task_name`, `task_id`, `result`, `duration` (s), `attempt` |
| `StepErrorEvent` | `step_index`, `task_name`, `task_id`, `error`, `attempt`, `max_attempts` |
| `StepRetryEvent` | `step_index`, `task_name`, `task_id`, `error`, `attempt`, `max_attempts`, `wait_time` |
| `PipelineCompleteEvent` | `result`, `duration` (s), `success_rate` |
| `PipelineErrorEvent` | `error`, `failed_steps` |

```python
from taskiq_flow.hooks import PipelineErrorEvent, StepErrorEvent

event = StepErrorEvent(
    pipeline_id="my_pipeline",
    step_index=1,
    task_name="failing_task",
    task_id="abc",
    error="ValueError: invalid input",
)
await hook_manager.dispatch(event)
```

---

## Intégration WebSocket (FastAPI)

Taskiq-Flow utilise une intégration WebSocket **FastAPI uniquement**. Les événements WebSocket sont servis via une route FastAPI `WebSocket` à `/ws/{pipeline_id}` dans votre application.

### setup_websocket_bridge

Connecte le système d'événements `HookManager` à la couche de transport WebSocket :

```python
from taskiq_flow.hooks import HookManager, setup_websocket_bridge

hook_manager = HookManager()
setup_websocket_bridge(hook_manager)
# Tous les événements du pipeline sont maintenant diffusés vers le transport WebSocket
```

Une fois le pont actif, montez l'endpoint WebSocket FastAPI dans votre application :

```python
from fastapi import FastAPI, WebSocket
from taskiq_flow.integration.websocket.fastapi_ws import fastapi_websocket_endpoint

app = FastAPI()

@app.websocket("/ws/{pipeline_id}")
async def ws_endpoint(websocket: WebSocket, pipeline_id: str):
    await fastapi_websocket_endpoint(websocket, pipeline_id)
```

Les clients se connectent à `ws://<host>:<port>/ws/<pipeline_id>` et reçoivent les événements du pipeline en temps réel.

### get_fastapi_ws_manager

Obtenir l'instance singleton `FastAPIWebSocketManager` :

```python
from taskiq_flow.integration.websocket.fastapi_ws import get_fastapi_ws_manager

manager = get_fastapi_ws_manager()
print(f"Canaux actifs : {manager.get_channel_ids()}")
print(f"Nombre de clients : {manager.get_client_count('pipeline_1')}")
```

### fastapi_websocket_endpoint

Gestionnaire de route WebSocket FastAPI. Utilisez-le comme callback de route :

```python
from taskiq_flow.integration.websocket.fastapi_ws import fastapi_websocket_endpoint

@app.websocket("/ws/{pipeline_id}")
async def ws_endpoint(websocket: WebSocket, pipeline_id: str):
    await fastapi_websocket_endpoint(websocket, pipeline_id)
```

L'endpoint accepte la connexion, souscrit le client au canal `pipeline_id`, suit la métrique de connexion et se déconnecte proprement à la déconnexion du client.

---

### Serveur Autonome (supprimé)

Le `PipelineWebSocketServer` basé sur picows a été supprimé en v1.1. Montez
l'endpoint FastAPI ci-dessus à la place.

---

## Filtrage d'Événements

- **Par pipeline** : les clients se connectent à `/ws/{pipeline_id}` et ne
  reçoivent que les événements de ce pipeline.
- **Par callback** : `hook_manager.register(event_type, callback, filter_fn=...)`.
- **Côté client** : ignorez les valeurs de `event_type` inutiles dans le navigateur.

Il n'existe pas de filtre global sur ce que diffuse le pont WebSocket.

---

## Protocole WebSocket

### Connexion

Les clients se connectent via WebSocket standard vers la route FastAPI :

```
ws://localhost:8000/ws/mon_pipeline
```

Pour connexions sécurisées (WSS), terminer TLS au reverse proxy (nginx, Traefik).

### Abonnement

Après connexion, le client est déjà abonné au pipeline identifié par le chemin de l'URL. Messages d'abonnement supplémentaires possibles :

```json
{
  "type": "subscribe",
  "pipeline_id": "mon_pipeline"
}
```

Abonnement wildcard :

```json
{
  "type": "subscribe",
  "pipeline_id": "*"
}
```

Désabonnement :

```json
{
  "type": "unsubscribe",
  "pipeline_id": "mon_pipeline"
}
```

### Format Message (Serveur → Client)

Tous messages sont JSON avec champ `type` :

```json
{
  "type": "StepCompleteEvent",
  "pipeline_id": "pipeline_123",
  "task_name": "process_data",
  "timestamp": "2026-05-05T16:30:00Z"
}
```

Référence complète des champs dans le [Guide WebSocket]({{ '/fr/guides/websocket/' | relative_url }}).

---

## Route FastAPI de Référence

### Montage de l'Endpoint WebSocket

```python
from fastapi import FastAPI, WebSocket
from taskiq_flow.integration.websocket.fastapi_ws import fastapi_websocket_endpoint

app = FastAPI()

@app.websocket("/ws/{pipeline_id}")
async def ws_endpoint(websocket: WebSocket, pipeline_id: str):
    await fastapi_websocket_endpoint(websocket, pipeline_id)
```

### Interrogation des Clients Connectés

```python
from taskiq_flow.integration.websocket.fastapi_ws import get_fastapi_ws_manager

manager = get_fastapi_ws_manager()
nb_clients = manager.get_client_count("pipeline_1")
```

Les endpoints REST complets pour l'interrogation des clients et pipelines sont disponibles dans le module de routes API :

```python
from taskiq_flow.api.routes.websocket import router as ws_router
app.include_router(ws_router, prefix="/api")
```

---

## Coordination Multi-Worker

Pour plusieurs workers partageant l'état des événements via Redis :

```python
from taskiq_flow.transport import RedisPubSubTransport
from taskiq_flow.hooks.bridge import setup_websocket_bridge
import redis

redis_client = redis.Redis(host="localhost", port=6379)
transport = RedisPubSubTransport(redis_client)
setup_websocket_bridge(hook_manager, use_fastapi=True)
```

Tous les workers souscrivent au même canal Redis pub/sub ; les événements de n'importe quel worker sont diffusés à tous les clients WebSocket connectés à n'importe quel worker. Les connexions WebSocket sont toujours servies via l'application FastAPI.

> **Prérequis** : Installer l'extra `[brokers]` : `pip install "taskiq-flow[brokers]"` pour le support Redis.

---

## Considérations de Production

### Limites de Connexion

```python
import asyncio

# Limiter les connexions WebSocket concurrentes
MAX_CONNECTIONS = 1000
sémaphore = asyncio.Semaphore(MAX_CONNECTIONS)

# Dans le gestionnaire de connexion :
async def handle_connection(websocket):
    if not sémaphore.acquire(blocking=False):
        await websocket.close(code=1013, reason="Trop de connexions")
        return
    try:
        await websocket_service.handle(websocket)
    finally:
        sémaphore.release()
```

### Arrêt Gracieux

```python
async def shutdown():
    manager = get_fastapi_ws_manager()
    await manager.close_all()
```

### Monitoring

Exposer les métriques via l'endpoint de métriques intégré :

```python
@app.get("/ws/metrics")
async def ws_metrics():
    manager = get_fastapi_ws_manager()
    return {
        "canaux": manager.get_channel_ids(),
    }
```

### SSL/TLS

Terminez TLS au niveau d'un reverse proxy (nginx, Traefik) — jamais directement dans l'application :

```nginx
server {
    listen 443 ssl;
    location /ws {
        proxy_pass http://localhost:8000;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
    }
}
```

> **Note** : Le `PipelineWebSocketServer` historique avec SSL inline (`ssl_cert`/`ssl_key`) a été supprimé en v1.1. Utilisez un reverse proxy pour la terminaison TLS.

---

## Dépannage

| Problème | Diagnostic | Correction |
|----------|------------|------------|
| Clients ne reçoivent événements | `setup_websocket_bridge()` non appelé | Appeler avant démarrage pipeline |
| Connexion refusée | App FastAPI non démarrée | Lancer avec `uvicorn app:app` |
| Événements retardés | Filtre événements bloque | Vérifier configuration filtre |
| CPU élevé | Trop de connexions | Appliquer limites connexions |

---

## Résumé

| Composant | Rôle |
|-----------|------|
| `HookManager` | Collecte événements depuis pipelines |
| Sous-classes `BaseEvent` | Données événements structurées |
| `register(..., filter_fn=)` | Filtrer les événements par callback |
| `setup_websocket_bridge()` | Connecte HookManager au transport WebSocket |
| `FastAPIWebSocketManager` | Gestion des clients WebSocket (singleton) |
| `fastapi_websocket_endpoint()` | Gestionnaire de route WebSocket FastAPI |
| `Route FastAPI /ws/{pipeline_id}` | Endpoint WebSocket côté client |

**Configuration minimale FastAPI** :

```python
from fastapi import FastAPI, WebSocket
from taskiq_flow.integration.websocket.fastapi_ws import fastapi_websocket_endpoint
from taskiq_flow.hooks import HookManager, setup_websocket_bridge

hook_manager = HookManager()
setup_websocket_bridge(hook_manager)
pipeline = Pipeline(broker).with_hooks(hook_manager)

app = FastAPI()

@app.websocket("/ws/{pipeline_id}")
async def ws_endpoint(websocket: WebSocket, pipeline_id: str):
    await fastapi_websocket_endpoint(websocket, pipeline_id)
```

---

*Pour détails implémentation client, voir le [Guide WebSocket]({{ '/fr/guides/websocket/' | relative_url }}). Pour stratégies filtrage, section 7 de ce guide.*
