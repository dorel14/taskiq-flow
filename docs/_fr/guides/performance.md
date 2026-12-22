---
title: Guide d'Optimisation des Performances
nav_order: 27
color_scheme: dark
---
# Guide d'Optimisation des Performances

**Parallélisme conscient des ressources, optimisation mémoire et stratégies de mise à l'échelle**

> **Version** : {{ site.version }} | **Lié** : [Guide d'Exécution]({{ '/fr/guides/execution/' | relative_url }}), [Guide de Suivi]({{ '/fr/guides/tracking/' | relative_url }})

---

## Aperçu

Taskiq-Flow est conçu pour une exécution asynchrone hautes performances. Ce guide couvre les techniques d'optimisation pour maximiser le débit, minimiser la latence et utiliser efficacement les ressources système.

Sujets abordés :

- Réglage du parallélisme (`max_parallel`)
- Profilage CPU et RAM
- Profils de ressources des tâches
- Stratégies de gestion mémoire
- Identification des goulots d'étranglement
- Passage d'un worker unique à distribué

---

## 1. Comprendre le Paysage des Performances

L'optimisation des performances implique des compromis :

| Dimension | Ce qui est affecté | Compromis typique |
|-----------|--------------------|-------------------|
| **Concurrence** | Débit (tâches/seconde) | Utilisation mémoire, changement de contexte |
| **Parallélisme** | Utilisation CPU | Surcharge de coordination |
| **Latence** | Temps de complétion des tâches | Consommation de ressources |
| **Mémoire** | Capacité du jeu de données | Pauses GC, efficacité du cache |
| **I/O** | Appels services externes | Bande passante réseau, limites de connexions |

**Aperçu clé** : Le parallélisme de Taskiq-Flow est limité par les paramètres `max_parallel` à travers les étapes du pipeline, et par les ressources système disponibles (cœurs CPU, RAM).

---

## 2. Réglage du Parallélisme

### 2.1. Le Paramètre `max_parallel`

Contrôle l'exécution concurrente des tâches au niveau de l'étape :

{% raw %}
```python
# Pipeline Séquentiel
pipeline.map(process_item, items, max_parallel=10)  # Max 10 concurrentes

# Pipeline Dataflow : configuration au niveau pipeline
pipeline = DataflowPipeline(broker, max_parallel=20)

# MapReduce
mapped = await MapReduce.map(
    broker,
    process_item,
    items,
    max_parallel=15
)
```
{% endraw %}
**Comportement par défaut** : Sans `max_parallel`, Taskiq-Flow tente d'exécuter toutes les tâches indépendantes concurremment (essentiellement illimité). C'est acceptable pour les petits nombres (<100) mais dangereux pour les grands jeux de données.

### 2.2. Déterminer le `max_parallel` Optimal

#### Pour les Tâches Liées aux I/O (appels réseau, I/O disque)

{% raw %}
```python
# Attente I/O élevée, CPU faible : peut gérer beaucoup de tâches concurrentes
pipeline.map(fetch_url, url_list, max_parallel=50)
# Règle empirique : 2–5 × nombre de cœurs CPU
```
{% endraw %}
**Justification** : Pendant qu'une tâche attend le réseau, une autre utilise le CPU. Une haute concurrence sature les pipelines d'I/O.

#### Pour les Tâches Intensives en CPU (calculs, transcodage)

{% raw %}
```python
# Intensif en CPU : limiter au nombre de cœurs (ou légèrement plus)
import os
cpu_cores = os.cpu_count() or 4
pipeline.map(transcode, files, max_parallel=cpu_cores + 2)
# Règle empirique : cœurs CPU ± 2
```
{% endraw %}
**Justification** : Le GIL de Python limite le vrai parallélisme ; `asyncio` bénéficie toujours de plusieurs cœurs quand les tâches libèrent le GIL (NumPy, extensions C). Une sur-inscription entraîne des surcoûts de changement de contexte.

#### Pour les Charges de Travail Mixtes

Profilez et ajustez :

{% raw %}
```python
# Commencez prudent
for parallel in [5, 10, 20, 50]:
    start = time.time()
    await pipeline.kiq_dataflow(data)
    duration = time.time() - start
    print(f"Parallélisme {parallel} : {duration:.2f}s")
```
{% endraw %}
Trouvez le **coude de la courbe** — point où augmenter le parallélisme donne des rendements décroissants.

### 2.3. Limite de Parallélisme

Il n'existe pas de limite globale au processus. Limitez la concurrence par pipeline :

{% raw %}
```python
pipeline = DataflowPipeline.from_tasks(broker, [load, process, save])
pipeline.with_options(max_parallel=100)
```
{% endraw %}
Pour une limite globale, dimensionnez vos workers (`taskiq worker --workers N --max-async-tasks M`).

---

## 3. Ordonnancement Conscient des Ressources (expérimental)

`ExecutionEngine` peut réduire le parallélisme d'un niveau selon l'usage CPU/RAM.
C'est **expérimental** (émet `ExperimentalFeatureWarning`) et accessible seulement
en construisant le moteur vous-même ; `DataflowPipeline` ne l'active pas.

### 3.1. Déclarer les Besoins en Ressources

{% raw %}
```python
@broker.task
@pipeline_task(
    output="features",
    resources={"estimated_memory_mb": 4096, "estimated_cpu_cores": 2.0},
)
async def heavy_computation(data): ...
```
{% endraw %}
Ces indications sont stockées dans les métadonnées de la tâche. Elles ne sont
**pas** transmises au moteur automatiquement : passez-les via `resource_profiles` (ci-dessous).

### 3.2. Activation sur le Moteur

{% raw %}
```python
from taskiq_flow import ExecutionEngine

engine = ExecutionEngine(
    broker=broker,
    dag=dag,
    resource_aware=True,
    resource_profiles={
        "heavy_computation": {"estimated_memory_mb": 4096, "estimated_cpu_cores": 2.0},
    },
)
```
{% endraw %}
**Note** : cela limite seulement le nombre de tâches d'un niveau envoyées en même
temps depuis ce processus. Router une tâche vers un worker assez puissant n'est pas supporté.

---

## 4. Optimisation Mémoire

### 4.1. Éviter les Transferts de Données Volumineuses en Mémoire

Passez des références au lieu des données complètes :

{% raw %}
```python
#  Mauvais : copie le jeu de données complet pour chaque appel de tâche
pipeline.map(process, large_dataset)  # Chaque tâche reçoit une copie complète

#  Mieux : passez des identifiants, récupérez dans la tâche
@broker.task
def process(item_id: str):
    item = database.get(item_id)  # Récupération à la demande
    return process_item(item)

pipeline.map(process, item_ids)  # Seuls les IDs sont passés
```
{% endraw %}
### 4.2. Streamer les Gros Jeux de Données

Utilisez le découpage en chunks :

{% raw %}
```python
def chunked(iterable, chunk_size=100):
    for i in range(0, len(iterable), chunk_size):
        yield iterable[i:i + chunk_size]

for chunk in chunked(large_list, 100):
    results = await pipeline.kiq_dataflow(chunk)
    # Traitez les résultats avant le prochain chunk pour libérer la mémoire
```
{% endraw %}
### 4.3. Nettoyer les Résultats Après Utilisation

Les résultats de pipeline restent dans le stockage de suivi. Nettoyez après usage :

{% raw %}
```python
# Pas de suppression par pipeline : purgez les enregistrements plus vieux qu'un TTL
removed = await tracking.cleanup(ttl_seconds=86400)
```
{% endraw %}
Ou définissez un TTL sur le stockage :

{% raw %}
```python
RedisPipelineStorage(redis_url, ttl_seconds=86400)  # Suppression auto après 1 jour
```
{% endraw %}
---

## 5. Profilage & Détection des Goulots d'Étranglement

### 5.1. Chronométrage Intégré

Chaque étape enregistre la durée automatiquement (avec le suivi activé) :

{% raw %}
```python
status = await tracking.get_status(pipeline_id)
for step in status.steps:
    if step.started_at and step.finished_at:
        print(f"{step.task_name}: {(step.finished_at - step.started_at).total_seconds():.3f}s")
```
{% endraw %}
Identifiez les étapes les plus lentes → cibles d'optimisation.

### 5.2. Profilage Mémoire

Utilisez `tracemalloc` de Python :

{% raw %}
```python
import tracemalloc

tracemalloc.start()

# Exécutez le pipeline
await pipeline.kiq(data)

# Vérifiez l'usage mémoire
current, peak = tracemalloc.get_traced_memory()
print(f"Actuel : {current/1024/1024:.1f} Mo")
print(f"Pic : {peak/1024/1024:.1f} Mo")
tracemalloc.stop()
```
{% endraw %}
### 5.3. Profilage CPU

{% raw %}
```python
import cProfile
import pstats

profiler = cProfile.Profile()
profiler.enable()

await pipeline.kiq(data)

profiler.disable()
stats = pstats.Stats(profiler)
stats.sort_stats('cumulative')
stats.print_stats(20)  # Top 20 fonctions
```
{% endraw %}
### 5.4. Profilage Spécifique Asyncio

`uvloop` pour une boucle d'événements plus rapide :

{% raw %}
```python
import uvloop
uvloop.install()  # Remplace la boucle asyncio par défaut
```
{% endraw %}
Amélioration benchmark : `uvloop` peut fournir un gain 2×–3× pour les charges liées aux I/O.

---

## 6. Optimisation Base de Données / Services Externes

### 6.1. Pool de Connexions

Pour les bases de données (PostgreSQL, Redis), réutilisez les connexions :

{% raw %}
```python
from asyncpg import create_pool

pool = await create_pool(database="...", min_size=5, max_size=20)

@broker.task
async def db_task(query: str):
    async with pool.acquire() as conn:
        return await conn.fetch(query)
```
{% endraw %}
### 6.2. Opérations par Lots

Au lieu de nombreux petits appels, faites des lots :

{% raw %}
```python
#  N appels séparés
for item in items:
    await db.insert(item)

#  Insertion par lot unique
await db.bulk_insert(items)
```
{% endraw %}
### 6.3. Mise en Cache des Résultats

{% raw %}
```python
from functools import lru_cache

@broker.task
@lru_cache(maxsize=1000)
def expensive_computation(key: str):
    return compute(key)
```
{% endraw %}
Ou utilisez un cache Redis :

{% raw %}
```python
import redis
cache = redis.Redis(...)

@broker.task
async def cached_task(key: str):
    cached = await cache.get(key)
    if cached:
        return json.loads(cached)
    result = await compute(key)
    await cache.setex(key, 3600, json.dumps(result))
    return result
```
{% endraw %}
---

## 7. Mise à l'Échelle Distribuée

### 7.1. Workers Multiples

Mise à l'échelle horizontale en lançant plusieurs processus worker :

{% raw %}
```bash
# Terminal 1
taskiq worker --broker redis://localhost:6379

# Terminal 2
taskiq worker --broker redis://localhost:6379

# Terminal 3
taskiq worker --broker redis://localhost:6379
```
{% endraw %}
Tous les workers partagent le même broker (Redis) et traitent les tâches concurremment.

**Débit ≈ (# workers) × (tâches/worker/seconde)**.

### 7.2. Gestion du Pool de Workers

Utilisez un gestionnaire de processus (systemd, supervisord, Docker Compose) :

{% raw %}
```yaml
# docker-compose.yml
services:
  worker-1:
    image: taskiq-flow-worker
    command: taskiq worker --broker ${REDIS_URL}
  worker-2:
    image: taskiq-flow-worker
    command: taskiq worker --broker ${REDIS_URL}
  worker-3:
    image: taskiq-flow-worker
    command: taskiq worker --broker ${REDIS_URL}
```
{% endraw %}
### 7.3. Priorisation des Files

Routez les pipelines critiques vers des files dédiées :

{% raw %}
```python
@broker.task(queue="high_priority")
def critical_task(): ...

# Les workers peuvent être configurés pour traiter certaines files en priorité
```
{% endraw %}
### 7.4. Géodistribution

Pour des déploiements mondiaux à faible latence, déployez des workers dans plusieurs régions avec un broker global (Kafka) ou des clusters Redis régionaux avec réplication.

---

## 8. Benchmarking

Mesurez avant et après optimisation :

{% raw %}
```python
import time

async def benchmark(pipeline, iterations=10):
    durations = []
    for _ in range(iterations):
        start = time.perf_counter()
        result = await pipeline.kiq(data)
        await result.wait_result()
        duration = time.perf_counter() - start
        durations.append(duration)

    avg = sum(durations) / len(durations)
    p95 = sorted(durations)[int(0.95 * len(durations))]
    print(f"Moyenne: {avg:.3f}s, P95: {p95:.3f}s")
    return durations
```
{% endraw %}
**Métriques clés** :

- **Débit** : tâches/seconde
- **Latence P50/P95/P99** : médiane, 95ème, 99ème percentile
- **Pic mémoire** : mémoire résidente maximale
- **Utilisation CPU** : % de cœurs utilisés

---

## 9. Checklist Production

- [ ] Définir `max_parallel` adapté au type de tâche (CPU vs I/O)
- [ ] Utiliser le pool de connexions pour services externes
- [ ] Activer le stockage Redis pour le suivi (éviter les fuites mémoire)
- [ ] Définir un TTL sur le stockage de suivi/résultats
- [ ] Configurer les timeouts sur toutes les tâches
- [ ] Ajouter des politiques de retry avec backoff et jitter
- [ ] Surveiller l'usage mémoire et définir des alertes
- [ ] Profiler les tâches lentes avec cProfile/tracemalloc
- [ ] Mettre à l'échelle les workers horizontalement selon la profondeur de file
- [ ] Utiliser les priorités de file pour les pipelines critiques
- [ ] Implémenter la DLQ et réviser régulièrement les tâches échouées
- [ ] Tester les scénarios de panne (partitions réseau, pannes service)

---

## 10. Dépannage des Performances

### Pipeline Lent

**Étapes de diagnostic** :

1. Vérifiez les durées d'étapes dans le suivi :
{% raw %}
   ```python
   status = await tracking.get_status(pipeline_id)
   done = [s for s in status.steps if s.started_at and s.finished_at]
   slowest = max(done, key=lambda s: s.finished_at - s.started_at)
   print(f"Étape la plus lente : {slowest.task_name}")
   ```
{% endraw %}
2. Profilez avec cProfile pour voir où le temps est passé
3. Vérifiez que `max_parallel` n'est pas trop bas
4. Cherchez des I/O bloquants (utilisez des librairies async)

### Utilisation Mémoire Élevée

**Causes & corrections** :

| Cause | Correction |
|-------|------------|
| Gros jeu de données dans une seule étape | Découper les données, traiter par lots |
| Résultats s'accumulant dans le stockage de suivi | Définir TTL, supprimer après usage |
| Fuite mémoire dans le code de tâche | Profiler avec `tracemalloc`, corriger les fuites |
| Trop de tâches parallèles | Réduire `max_parallel` |

### Worker en Manque (Starvation)

**Symptôme** : Tâches en file mais non exécutées.

**Corrections** :
- Augmenter le nombre de processus workers
- Vérifier que le broker (Redis) a assez de connexions
- Chercher des tâches longues bloquant la file
- Envisager les priorités de tâches ou files séparées

---

## 11. Avancé : Exécuteurs Personnalisés

Pour des charges spécialisées, implémentez des exécuteurs personnalisés :

{% raw %}
```python
from taskiq_flow import ExecutionEngine
from taskiq_flow.dataflow import DAG

class GPUOptimizedEngine(ExecutionEngine):
    async def schedule_task(self, task_node, inputs):
        # Logique d'ordonnancement personnalisée : router les tâches GPU vers workers GPU
        if task_node.labels.get("requires_gpu"):
            return await self.gpu_worker_pool.submit(task_node, inputs)
        return await super().schedule_task(task_node, inputs)

engine = GPUOptimizedEngine(broker, dag)
results = await engine.execute(inputs)
```
{% endraw %}
### 11.1. ResourceAwareExecutor et TaskResourceProfile

TaskIQ-Flow fournit un exécuteur conscient des ressources qui peut être utilisé
pour calculer le parallélisme optimal selon les ressources CPU et mémoire :

{% raw %}
```python
from taskiq_flow import pipeline_task
from taskiq_flow.optimization import ResourceAwareExecutor, TaskResourceProfile
from taskiq_flow.pipeline import DataflowPipeline

# Définir un profil de ressources pour les tâches lourdes
heavy_profile = TaskResourceProfile(
    estimated_memory_mb=2048,
    estimated_cpu_cores=4.0,
)

@broker.task
@pipeline_task(output="heavy_result", resources=heavy_profile.model_dump())
def heavy_computation(data: dict) -> dict:
    """Cette tâche nécessite 4 cœurs CPU et 2 Go de RAM."""
    return process_heavy_data(data)

# Configurer l'exécuteur pour calculer le parallélisme optimal
executor = ResourceAwareExecutor(
    max_cpu_percent=80.0,
    max_memory_percent=80.0,
    min_parallel=1,
    max_parallel=20,
)

# Obtenir le parallélisme optimal pour la tâche
optimal_parallel = executor.get_optimal_parallelism(
    task_memory_estimate=2048,
    task_cpu_estimate=4.0,
)

# Construire le pipeline avec le parallélisme optimal
pipeline = DataflowPipeline.from_tasks(
    broker,
    [heavy_computation],
    max_parallel=optimal_parallel,
)
results = await pipeline.kiq_dataflow(data=input_data)
```
{% endraw %}
`ResourceAwareExecutor` évalue les profils de ressources des tâches et calcule
le parallélisme optimal via `get_optimal_parallelism()`. Utilisez cette valeur
pour configurer `max_parallel` du pipeline avant d'appeler `kiq_dataflow()`.

## 13. Résumé

L'optimisation des performances est itérative :

1. **Mesurer** — établir une baseline avec des benchmarks
2. **Identifier** — trouver les goulots avec le profilage
3. **Régler** — ajuster `max_parallel`, profils de ressources, batch
4. **Mettre à l'échelle** — ajouter des workers, optimiser services externes
5. **Surveiller** — suivre les métriques en production
6. **Répéter** — l'optimisation ne s'arrête jamais

---

## Prochaines Étapes

- **[Guide de Suivi]({{ '/fr/guides/tracking/' | relative_url }})** — Surveiller les métriques des pipelines
- **[Guide Dataflow]({{ '/fr/guides/dataflow/' | relative_url }})** — Guide complet sur les pipelines DAG et l'architecture dataflow
- **[Guide API]({{ '/fr/guides/api/' | relative_url }})** — Construire des tableaux de bord pour la performance
- **[Exemple : Pipeline Audio Dataflow]({{ '/fr/examples/dataflow-audio-pipeline/' | relative_url }})** — Voir l'optimisation en action

---

 *Allez vite, mais mesurez d'abord.*
