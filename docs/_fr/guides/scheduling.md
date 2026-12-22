---
title: Guide de Planification des Pipelines
nav_order: 25
---
# Guide de Planification des Pipelines

**Planification cron, intervalles et exécutions uniques**

> **Version** : {{ site.version }} | **Lié** : [Guide d'Exécution]({{ '/fr/guides/execution/' | relative_url }}), [Guide de Suivi]({{ '/fr/guides/tracking/' | relative_url }})

---

## Aperçu

Taskiq-Flow propose deux planificateurs :

| Planificateur | Moteur | S'exécute où | À utiliser quand |
|---------------|--------|--------------|------------------|
| `PipelineScheduler` | APScheduler, dans votre processus | Le processus qui appelle `start()` | Vous voulez gérer des jobs cron/intervalle/uniques depuis Python |
| `LabelBasedScheduler` | Le planificateur de taskiq (`LabelScheduleSource`) | Le processus `taskiq scheduler` | Vous utilisez déjà `taskiq scheduler` |

Les deux ne font qu'**enfiler** le pipeline (`pipeline.kiq()`) : les étapes s'exécutent sur vos workers.

---

## 1. Démarrage Rapide

> **Prérequis** : installez l'extra `scheduler` :
> `pip install "taskiq-flow[scheduler]"`
> Sans lui, `PipelineScheduler` lève `ImportError` à la construction.

```python
from taskiq_flow import Pipeline, PipelineScheduler

pipeline = Pipeline(broker, my_task).call_next(another_task)
pipeline.pipeline_id = "mon-pipeline"  # id stable, voir section 4

scheduler = PipelineScheduler(broker)  # nécessite taskiq-flow[scheduler]

job_id = await scheduler.schedule(
    pipeline,
    cron="* * * * *",       # chaque minute
    args=("some", "data"),  # passés à pipeline.kiq()
)

await scheduler.start()     # tourne en arrière-plan de cette boucle d'événements
# ... garder l'application en vie ...
await scheduler.shutdown()
```

---

## 2. PipelineScheduler

### 2.1. Initialisation

```python
PipelineScheduler(broker, scheduler=None, job_store_url=None)
```

| Paramètre | Défaut | Description |
|-----------|--------|-------------|
| `broker` | requis | Broker utilisé pour enfiler le pipeline |
| `scheduler` | nouvel `AsyncIOScheduler()` | Votre propre instance APScheduler |
| `job_store_url` | `"sqlite:///./scheduler_jobs.db"` | Où les jobs sont persistés |

**Job stores** (choisis selon le schéma de l'URL) :

| URL | Store | Nécessite |
|-----|-------|-----------|
| `sqlite:///chemin.db` (défaut) | `SQLAlchemyJobStore` d'APScheduler | `sqlalchemy` |
| `postgresql://…`, `mysql://…` | `SQLAlchemyJobStore` d'APScheduler | `sqlalchemy` + un driver DB synchrone |
| `redis://`, `rediss://`, `unix://` | `RedisJobStore` d'APScheduler | `redis` |

Si le paquet du backend manque, le planificateur se rabat sur un store en
mémoire et logue un avertissement : les jobs sont alors perdus au redémarrage.
Tout autre schéma lève `ValueError`.

> Les stores persistants sérialisent les jobs avec pickle : n'utilisez qu'une base
> ou un Redis où des clients non fiables ne peuvent pas écrire.

### 2.2. Démarrer & Arrêter

```python
await scheduler.start()
await scheduler.shutdown(wait=True)  # attend les jobs en cours
```

Appelez `start()` depuis une boucle d'événements active (par exemple le
lifespan FastAPI ou le hook de démarrage de vos workers).

---

## 3. Méthodes de Planification

Chaque méthode renvoie l'id du job APScheduler.

### 3.1. Cron

```python
await scheduler.schedule(
    pipeline,
    cron="0 9 * * 1-5",      # 09:00 du lundi au vendredi
    args=(), kwargs=None,
    timezone="Europe/Paris",  # défaut "UTC"
    misfire_grace_time=300,   # retard toléré pour une exécution, en secondes
    jitter=30,                # délai aléatoire jusqu'à 30 s
)
```

L'expression a les cinq champs classiques : `minute heure jour mois jour_semaine`.

| Expression | Signification |
|------------|---------------|
| `* * * * *` | Chaque minute |
| `*/15 * * * *` | Toutes les 15 minutes |
| `0 2 * * *` | Chaque jour à 02:00 |
| `0 0 1 * *` | Premier jour de chaque mois |

### 3.2. Intervalle

```python
await scheduler.schedule_interval(pipeline, hours=0, minutes=5, seconds=0, jitter=None)
```

### 3.3. Exécution Unique

```python
from datetime import datetime, timedelta, timezone

await scheduler.schedule_at(pipeline, run_at=datetime.now(timezone.utc) + timedelta(minutes=10))
```

`schedule_at` et `schedule_interval` acceptent les mêmes paramètres `args`,
`kwargs`, `timezone` et `misfire_grace_time` que `schedule`.

### 3.4. Fabriques de Triggers

`taskiq_flow.scheduling` exporte aussi des fabriques de triggers APScheduler,
utiles si vous pilotez APScheduler vous-même (`scheduler.scheduler`) :

```python
from taskiq_flow.scheduling import create_cron_trigger, every_day, in_minutes

trigger = create_cron_trigger("0 9 * * *", timezone="UTC")
quotidien = every_day(hour=2)
bientot = in_minutes(5)
```

---

## 4. Les Pipelines sont Stockés par Id

Les job stores gardent l'**id** du pipeline, pas l'objet (un pipeline contient
son broker, qui ne peut pas être persisté). Quand un job se déclenche, le
pipeline est recherché dans le registre `Pipeline` du processus en cours.

- Avec le store en mémoire, rien d'autre à faire.
- Avec un store persistant, donnez au pipeline un `pipeline_id` **stable** et
  recréez-le au démarrage, avant `scheduler.start()`. Un job dont le pipeline
  n'est pas enregistré logue une erreur et lève `LookupError`.

```python
def build_pipelines() -> None:
    etl = Pipeline(broker, extract).call_next(load)
    etl.pipeline_id = "etl-quotidien"
    Pipeline.register_pipeline(etl)  # fait aussi par schedule()
```

> Avec le suivi activé, `kiq()` donne à chaque exécution un nouveau `pipeline_id`
> pour l'enregistrement de suivi. Le planificateur garde l'id capturé à la planification.

---

## 5. Gestion des Jobs

```python
jobs = scheduler.list_jobs()          # objets Job d'APScheduler (pas awaitable)
for job in jobs:
    print(job.id, job.trigger, job.next_run_time)

await scheduler.pause_job(job_id)     # True si trouvé
await scheduler.resume_job(job_id)
await scheduler.remove_job(job_id)
```

Pour le reste (inspecter, replanifier, modifier), utilisez l'instance
APScheduler sous-jacente, `scheduler.scheduler` :

```python
from taskiq_flow.scheduling import create_cron_trigger

job = scheduler.scheduler.get_job(job_id)
scheduler.scheduler.reschedule_job(job_id, trigger=create_cron_trigger("0 */2 * * *"))
```

---

## 6. Suivi des Exécutions Planifiées

Une exécution planifiée est un `pipeline.kiq()` normal, le suivi fonctionne donc comme d'habitude :

```python
tracking = PipelineTrackingManager().with_auto_storage(broker)
pipeline.with_tracking(tracking)

await scheduler.schedule(pipeline, cron="*/5 * * * *")

recents = await tracking.list_recent(limit=20)
for run in recents:
    print(run.pipeline_id, run.status, run.started_at)
```

Voir la [Référence API Suivi]({{ '/fr/api/tracking/' | relative_url }}).

---

## 7. Exécutions Manquées

- **`misfire_grace_time`** (par job, défaut 300 s) : une exécution en retard
  de plus que cette durée est sautée.
- Sinon, les défauts d'APScheduler s'appliquent : `coalesce=True` (plusieurs
  exécutions manquées n'en font qu'une) et `max_instances=1`. Pour les changer,
  passez votre propre planificateur :

```python
from apscheduler.schedulers.asyncio import AsyncIOScheduler

scheduler = PipelineScheduler(
    broker,
    scheduler=AsyncIOScheduler(job_defaults={"coalesce": False, "max_instances": 2}),
)
```

---

## 8. Fuseaux Horaires

Chaque méthode de planification prend `timezone=` (nom IANA, défaut `"UTC"`).

---

## 9. Gestion des Erreurs

Le planificateur ne fait qu'enfiler le pipeline ; les échecs de tâches ont lieu sur les workers.

- **Erreurs d'envoi** (broker indisponible, id de pipeline inconnu) : loguées par
  `taskiq_flow.scheduling.scheduler` puis relancées vers APScheduler, qui les
  logue et conserve la planification.
- **Échecs et retries des tâches** : gérés par le pipeline ; déclarez les retries
  sur les tâches avec `@pipeline_task(retries=...)` (voir [Guide Retry]({{ '/fr/guides/retry/' | relative_url }})).
- **Dead letter queues** : dépendent du broker (par exemple `taskiq-aio-pika`
  ou `taskiq-redis`, installés avec `taskiq-flow[brokers]`).

Pour être prévenu des jobs en échec, utilisez un listener APScheduler :

```python
from apscheduler.events import EVENT_JOB_ERROR

def on_job_error(event):
    logger.error("Job %s en échec : %s", event.job_id, event.exception)

scheduler.scheduler.add_listener(on_job_error, EVENT_JOB_ERROR)
```

---

## 10. Surveillance

```python
def scheduler_health() -> dict:
    jobs = scheduler.list_jobs()
    prochaines = [j.next_run_time for j in jobs if j.next_run_time]
    return {
        "running": scheduler.scheduler.running,
        "scheduled_jobs": len(jobs),
        "next_run": min(prochaines) if prochaines else None,
    }
```

Les logs passent par le logger `taskiq_flow.scheduling.scheduler`.

---

## 11. Production

- **Un seul processus planificateur.** APScheduler 3 ne coordonne pas plusieurs
  planificateurs sur un même job store : chacun déclencherait les mêmes jobs.
  Lancez `PipelineScheduler` dans un processus dédié (pas dans chaque worker).
- **Persistez les jobs** avec SQLite (un seul hôte), PostgreSQL/MySQL ou Redis,
  et recréez les pipelines avec des ids stables au démarrage (section 4).
- **Pipelines longs** : ce n'est pas l'affaire du planificateur, qui ne fait
  qu'enfiler. Bornez la durée des tâches avec le label taskiq `timeout`.

### 11.1. JobPersistenceManager (optionnel)

`JobPersistenceManager` est un store SQLAlchemy async séparé, pour vos propres
métadonnées de jobs et votre historique d'exécution. `PipelineScheduler` ne l'utilise pas.

```python
from datetime import datetime, timezone
from taskiq_flow.scheduling import JobPersistenceManager, PipelineExecution, SchedulerJob

storage = JobPersistenceManager(db_url="sqlite+aiosqlite:///jobs.db")

await storage.save_job(SchedulerJob(id="job_001", pipeline_id="etl-quotidien", label="ETL quotidien", cron="0 2 * * *"))
jobs = await storage.load_jobs()

await storage.save_execution_history(
    "job_001",
    PipelineExecution(job_id="job_001", pipeline_id="etl-quotidien", status="success",
                      completed_at=datetime.now(timezone.utc), duration_seconds=45.2),
)
historique = await storage.get_execution_history("job_001", limit=10)
```

---

## 12. LabelBasedScheduler (taskiq scheduler)

`LabelBasedScheduler` écrit la planification dans les labels de tâche lus par
`LabelScheduleSource` de taskiq ; le processus `taskiq scheduler` envoie ensuite l'exécution.

```python
from taskiq.scheduler.scheduler import TaskiqScheduler
from taskiq.schedule_sources import LabelScheduleSource
from taskiq_flow.scheduling import LabelBasedScheduler

label_scheduler = LabelBasedScheduler(broker)
await label_scheduler.schedule_with_label(pipeline, label="rapport-quotidien", cron="0 9 * * *")
# ou interval_seconds=3600 à la place de cron

taskiq_scheduler = TaskiqScheduler(broker, sources=[LabelScheduleSource(broker)])
```

- Enregistrez les planifications dans **chaque** processus qui importe le broker
  (planificateur et workers), à l'import, avec les mêmes `pipeline_id` : la
  tâche planifiée porte le nom de l'id du pipeline.
- `list_schedules()`, `get_schedule(label)`, `enable_schedule(label)`,
  `disable_schedule(label)` et `remove_schedule(label)` gèrent les planifications
  de ce processus ; `taskiq scheduler` prend les changements en compte au démarrage.

`DataflowPipeline.schedule_with_cron(scheduler, label, cron, **inputs)` et
`schedule_with_interval(...)` sont des raccourcis vers ce même planificateur.

---

## 13. Patterns Courants

### 13.1. ETL Quotidien

```python
etl = Pipeline(broker, extract).call_next(transform).call_next(load)
etl.pipeline_id = "etl-quotidien"
await scheduler.schedule(etl, cron="0 2 * * *", timezone="Europe/Paris")
```

### 13.2. Health Check Périodique

```python
await scheduler.schedule_interval(health_pipeline, minutes=5)
```

### 13.3. Planification Dynamique

```python
job_id = await scheduler.schedule(pipeline, cron="*/10 * * * *")
...
await scheduler.remove_job(job_id)
```

### 13.4. Pipelines Chaînés

Planifiez le premier pipeline et laissez sa dernière tâche déclencher le suivant
(`await next_pipeline.kiq(result)`), plutôt que de deviner une seconde heure cron.

---

## 14. Dépannage

| Symptôme | Cause probable | Correctif |
|----------|----------------|-----------|
| Les jobs ne s'exécutent jamais | `start()` non appelé, ou boucle arrêtée | `await scheduler.start()` dans un processus durable |
| `LookupError: Pipeline '…' is not registered` | Store persistant, pipeline non recréé après redémarrage | Le recréer avec le même `pipeline_id` avant `start()` |
| Jobs exécutés deux fois | Plusieurs planificateurs sur un même job store | Un seul planificateur |
| Jobs perdus au redémarrage | Repli sur le store mémoire (`sqlalchemy`/`redis` absent) | Installer le paquet ; voir l'avertissement au démarrage |
| Mauvaise heure | Fuseau par défaut UTC | Passer `timezone=` |

---

## 15. Résumé

| Besoin | API |
|--------|-----|
| Cron | `await scheduler.schedule(pipeline, cron="* * * * *")` |
| Intervalle | `await scheduler.schedule_interval(pipeline, minutes=5)` |
| Unique | `await scheduler.schedule_at(pipeline, run_at=dt)` |
| Gestion | `list_jobs()`, `pause_job()`, `resume_job()`, `remove_job()` |
| Persistance | `job_store_url=` SQLite / PostgreSQL / MySQL / Redis |
| taskiq scheduler | `LabelBasedScheduler.schedule_with_label()` |

---

## Prochaines Étapes

- **[Guide Retry]({{ '/fr/guides/retry/' | relative_url }})** — Récupération d'erreurs et politiques de retry
- **[Guide Performance]({{ '/fr/guides/performance/' | relative_url }})** — Optimiser les pipelines planifiés
- **[Guide de Suivi]({{ '/fr/guides/tracking/' | relative_url }})** — Suivre l'historique des jobs planifiés
