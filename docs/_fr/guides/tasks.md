---
title: Guide des Tâches
nav_order: 21
---
# Guide des Tâches

**Définition des tâches, décorateurs, métadonnées et gestion des ressources**

> **Version** : {{ site.version }} | **Lié** : [Guide des Pipelines]({{ '/fr/guides/pipelines/' | relative_url }}), [Guide d'Exécution]({{ '/fr/guides/execution/' | relative_url }})

---

## Aperçu

Les tâches sont les blocs de construction fondamentaux des pipelines Taskiq-Flow. Ce guide couvre :

- Définition des tâches avec `@broker.task`
- Le décorateur `@pipeline_task` pour les pipelines dataflow
- Métadonnées et annotations des tâches
- Profils de ressources et contraintes
- Configuration des retentatives
- Spécification des entrées/sorties

---

## 1. Qu'est-ce qu'une Tâche ?

Une **Tâche** est une fonction asynchrone qui peut être exécutée par un broker Taskiq, éventuellement avec une logique de retry, des timeouts et des métadonnées pour l'orchestration de pipeline.

### Définition Minimale d'une Tâche

```python
from taskiq import InMemoryBroker

broker = InMemoryBroker()

@broker.task
async def my_task(value: int) -> int:
    return value * 2
```

**Exigences** :

- Doit être une fonction `async def` (ou `def` normale pour les tâches synchrones)
- Doit être décorée avec `@broker.task` (ou `@broker.task(...)` avec options)
- Peut accepter n'importe quels paramètres sérialisables
- Doit retourner une valeur sérialisable en JSON

---

## 2. Décorateurs de Tâche

### 2.1. `@broker.task` — Tâche de Base

```python
@broker.task
def add(a: int, b: int) -> int:
    return a + b
```

**Options** :

```python
@broker.task(
    timeout=30,           # Secondes avant timeout de la tâche
    retry_policy=None,    # RetryPolicy personnalisée (voir Guide des Retentatives)
    max_retries=3,        # Remplacer la valeur globale par défaut
    queue="default",      # Router vers une file spécifique
    labels={"type": "cpu"} # Métadonnées labels personnalisées
)
async def slow_task():
    await asyncio.sleep(10)
    return "done"
```

### 2.2. `@pipeline_task` — Annotation Dataflow

Pour `DataflowPipeline`, utilisez `@pipeline_task(output=...)` pour déclarer ce que la tâche produit :

```python
from taskiq_flow import pipeline_task

@broker.task
@pipeline_task(output="features")
def extract(data: list[str]) -> dict:
    return {"features": compute_features(data)}

# La tâche en aval reçoit automatiquement le paramètre 'features' :
@broker.task
@pipeline_task(output="tags")
def tag(features: dict) -> list[str]:
    # 'features' est automatiquement passé depuis extract_task
    return generate_tags(features)
```

**Paramètres** :

| Paramètre | Type | Défaut | Description |
|-----------|------|--------|-------------|
| `output` | `str` | requis | Nom de la sortie |
| `inputs` | `list[str] \| None` | inféré | Entrées (inférées depuis les paramètres de la fonction si omis) |
| `retries` | `int` | `0` | Tentatives en plus de la première |
| `retry_delay` | `float` | `1.0` | Délai du premier retry (secondes) |
| `retry_backoff` | `float` | `2.0` | Multiplicateur du délai à chaque tentative |
| `retry_jitter` | `bool` | `True` | Jitter aléatoire ±10 % sur chaque délai |
| `max_retry_time` | `int` | `300` | Durée maximale de tous les retries (secondes) |
| `resources` | `dict \| None` | `None` | Indications de ressources, ex. `{"estimated_memory_mb": 500}` |

Pour plusieurs sorties, utilisez [`@pipeline_task_multi_output`](#23-pipeline_task_multi_output--alternative).

### 2.3. `@pipeline_task_multi_output` — Alternative

Déclare plusieurs sorties ; la tâche renvoie un dict indexé par nom de sortie :

```python
from taskiq_flow import pipeline_task_multi_output

@broker.task
@pipeline_task_multi_output(outputs={"x": int, "y": int})
def split(value: int) -> dict[str, int]:
    return {"x": value // 2, "y": value % 2}
```

---

## 3. Métadonnées des Tâches

### 3.1. Nom et Labels

Le nom et les labels relèvent de `@broker.task(task_name=None, **labels)` de taskiq :

```python
@broker.task(task_name="process_audio_track", category="audio_processing", priority="high")
async def process_track(track_id: str) -> dict:
    return {"track": track_id, "status": "processed"}
```

### 3.2. Lire les Métadonnées de Pipeline

```python
from taskiq_flow import get_pipeline_metadata

meta = get_pipeline_metadata(extract_spectrogram)
# {"output": "spectrogram", "inputs": [...], "retries": 0, "is_pipeline_task": True, ...}
```

Utilisez la docstring de la fonction pour une description lisible.

---

## 4. Indications de Ressources (expérimental)

`@pipeline_task(resources=...)` stocke des estimations CPU/RAM dans les métadonnées :

```python
@broker.task
@pipeline_task(
    output="features",
    resources={"estimated_memory_mb": 2048, "estimated_cpu_cores": 2.0},
)
def heavy_computation(data): ...
```

Elles ne servent qu'à `ExecutionEngine(resource_aware=True, resource_profiles=...)`,
qui est expérimental et ne route pas les tâches vers des workers précis. Voir le
[Guide Performance]({{ '/fr/guides/performance/' | relative_url }}).

---

## 5. Spécification des Entrées/Sorties

### 5.1.Annotations de Type pour la Documentation

```python
@broker.task
async def process(
    text: str,                   # Entrée requise
    max_length: int = 100,       # Optionnel avec valeur par défaut
    *,
    strict: bool = False         # Argument mot-clé uniquement
) -> dict:
    return {"processed": text[:max_length]}
```

### 5.2. Modèles Pydantic (Recommandé pour Données Complexes)

```python
from pydantic import BaseModel

class AudioFeatures(BaseModel):
    duration: float
    tempo: float
    key: str

@broker.task
async def extract_features(audio_path: str) -> AudioFeatures:
    # Pydantic valide et sérialise automatiquement
    return AudioFeatures(duration=180.0, tempo=120.0, key="C")
```

### 5.3. Retourner Plusieurs Valeurs

Les tâches peuvent retourner n'importe quel type sérialisable en JSON. Pour publier
plusieurs sorties nommées, retournez un dict et déclarez-les avec `@pipeline_task_multi_output` :

```python
@broker.task
@pipeline_task_multi_output(outputs={"head": str, "tail": str})
def split(data: str) -> dict[str, str]:
    return {"head": data[:10], "tail": data[10:]}
# Produit deux sorties : "head" et "tail"
```

---

## 6. Configuration des Retentatives

### 6.1. Retry au Niveau Tâche

```python
@broker.task
@pipeline_task(
    output="payload",
    retries=3,          # tentatives en plus de la première
    retry_delay=5.0,    # premier délai, secondes
    retry_backoff=2.0,  # multiplicateur exponentiel
)
async def flaky_task():
    # Réessayée jusqu'à 3 fois, délais d'environ 5s, 10s, 20s (±10 % de jitter)
    possibly_fails()
```

### 6.2. Retry au Niveau Pipeline

Il n'existe pas de politique de retry pour tout le pipeline : déclarez `retries`
sur chaque tâche avec `@pipeline_task(retries=..., retry_delay=..., retry_backoff=...)`
(voir le [Guide Retry]({{ '/fr/guides/retry/' | relative_url }})).

### 6.3. Retry Conditionnel

Ne réessayez que pour des exceptions spécifiques :

```python
from taskiq.exceptions import RetryException

@broker.task
async def task_with_conditional_retry():
    try:
        call_external_api()
    except NetworkError:
        raise RetryException("Erreur réseau, réessai autorisé")
    except ValidationError:
        raise  # Échec immédiat, pas de réessai
```

Les stratégies de retry détaillées sont couvertes dans le [Guide des Retentatives]({{ '/fr/guides/retry/' | relative_url }}).

---

## 7. Découverte & Registre des Tâches

### 7.1. Découverte Automatique

`DataflowPipeline.from_tasks()` détecte automatiquement les dépendances via les annotations de type et les décorateurs `@pipeline_task`.

### 7.2. Enregistrement Manuel

Pour des pipelines dynamiques, utilisez `DataflowRegistry` :

```python
from taskiq_flow import DataflowRegistry, get_pipeline_metadata

registry = DataflowRegistry()

# Enregistrer avec un mapping E/S explicite
registry.register_task(
    task=process_data,
    output="processed",
    inputs=["raw"]  # dépend de la tâche qui produit "raw"
)

# Découverte depuis un module
import my_tasks
for task in my_tasks.ALL_TASKS:
    meta = get_pipeline_metadata(task)
    registry.register_task(task, output=meta["output"], inputs=meta["inputs"])
```

Voir `examples/registry_discovery_example.py`.

---

## 8. Écriture de Tâches Testables

Les tâches doivent être des fonctions pures pour faciliter les tests :

```python
@broker.task
def process(data: dict) -> dict:
    # Fonction pure : la sortie dépend uniquement de l'entrée
    return {"result": data["value"] * 2}

# Test unitaire
def test_process():
    assert process({"value": 5}) == {"result": 10}
```

**Test avec broker** :

```python
import pytest
from taskiq import InMemoryBroker

@pytest.fixture
def test_broker():
    return InMemoryBroker(await_inplace=True)

async def test_task_execution(test_broker):
    @test_broker.task
    async def my_task(x: int) -> int:
        return x + 1

    result = await my_task.kiq(5)
    value = await result.wait_result()
    assert value.return_value == 6
```

---

## 9. Motifs Courants

### 9.1. Idempotence

Concevez les tâches pour être ré-exécutables en toute sécurité :

```python
@broker.task
@pipeline_task(output="user_processed")
def process_user(user_id: str) -> dict:
    # Vérifie si déjà traité
    if cache.get(f"processed:{user_id}"):
        return {"status": "already_done"}
    # Exécute le traitement
    result = heavy_compute(user_id)
    cache.set(f"processed:{user_id}", result, ttl=3600)
    return result
```

### 9.2. Composabilité

Décomposez la logique complexe en petites tâches réutilisables :

```python
@broker.task
def validate(data): ...

@broker.task
def transform(data): ...

@broker.task
def enrich(data): ...

# Composition dans plusieurs pipelines
pipeline1 = Pipeline(broker).call_next(validate).call_next(transform)
pipeline2 = Pipeline(broker).call_next(validate).call_next(enrich)
```

### 9.3. Rapports de Progression

Pour les tâches longues, signalez la progression via des callbacks ou logs :

```python
@broker.task
async def long_task(items: list, progress_callback=None):
    for i, item in enumerate(items):
        result = process(item)
        if progress_callback:
            await progress_callback(i / len(items))
    return "done"
```

---

## 10. Antipatterns à Éviter

| Anti-pattern | Pourquoi c'est mauvais | Meilleure approche |
|--------------|----------------------|-------------------|
| Effets de bord dans les tâches | Rend les tests difficiles, logique obscure | Gardez les tâches pures ; utilisez `.call_after()` pour les effets de bord |
| Retours de valeurs volumineux | Mémoire élevée, sérialisation lente | Stockez les résultats volumineux en externe (DB, S3) ; retournez une référence |
| État mutable partagé | Conditions de course en parallèle | Chaque tâche indépendante ; passez les données via les retours |
| I/O bloquant sans async | Bloque la boucle d'événements | Utilisez des librairies async (aiohttp, asyncpg, etc.) |
| Tâches trop grosses | Difficile à réutiliser, tester, déboguer | Découpez en tâches plus petites et ciblées |

---

## 11. Résumé

Les tâches Taskiq-Flow sont :

- **Flexibles** — Fonctions Python classiques avec `@broker.task`
- **Observables** — Métadonnées, labels et suivi
- **Résilientes** — Politiques de retry, timeouts, gestion d'erreurs
- **Composables** — Petites fonctions combinées en workflows complexes
- **Conscientes des ressources** — Profils CPU/RAM pour un ordonnancement optimisé

---

## Prochaines Étapes

- **[Types de Pipelines]({{ '/fr/guides/pipelines/' | relative_url }})** — Construire des workflows avec des tâches
- **[Guide d'Exécution]({{ '/fr/guides/execution/' | relative_url }})** — Exécuter les pipelines et gérer les résultats
- **[Guide des Retentatives]({{ '/fr/guides/retry/' | relative_url }})** — Stratégies robustes de récupération d'erreurs

---

*Les tâches sont vos atomes de workflow. Apprenez à les composer dans [Pipelines]({{ '/fr/guides/pipelines/' | relative_url }}).*
