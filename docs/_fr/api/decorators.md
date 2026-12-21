---
permalink: /fr/api/decorators/
title: 'Référence API: Décorateurs'
nav_order: 31
color_scheme: dark
---
# Référence API: Décorateurs

**Décorateurs de tâches, @pipeline_task, et utilitaires**

> **Version** : {VERSION} | **Module** : `taskiq_flow.decorators`

---

## Aperçu

Le décorateur `@pipeline_task` annote les tâches taskiq avec des déclarations de sortie, permettant la résolution automatique de dépendances dans DataflowPipeline.

---

## @pipeline_task

Marque une tâche avec ce qu'elle produit pour les consommateurs en aval.

{% raw %}
```python
from taskiq_flow import pipeline_task

@broker.task
@pipeline_task(output="features")
def extract(données: list[str]) -> dict:
    return compute_features(données)
```
{% endraw %}
**Paramètres**:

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

Pour plusieurs sorties, utilisez [`@pipeline_task_multi_output`](#pipeline_task_multi_output).

### Sortie unique (plus courant)

{% raw %}
```python
@broker.task
@pipeline_task(output="données_traitées")
def process(données_brutes: str) -> dict:
    return {"result": données_brutes.upper()}
```
{% endraw %}
### Sorties multiples

{% raw %}
```python
from taskiq_flow import pipeline_task_multi_output

@broker.task
@pipeline_task_multi_output(outputs={"features": dict, "metadata": dict})
def split_output(audio: np.ndarray) -> dict:
    return {
        "features": extract_features(audio),
        "metadata": extract_meta(audio),
    }  # chaque clé devient une sortie
```
{% endraw %}

Les tâches en aval peuvent consommer soit sortie:

{% raw %}
```python
@broker.task
@pipeline_task(output="tags")
def tag(features: dict): ...  # consomme sortie 'features'

@broker.task
@pipeline_task(output="info")
def describe(metadata: dict): ...  # consomme sortie 'metadata'
```
{% endraw %}
---

## @pipeline_task_multi_output

Déclare plusieurs sorties. `outputs` associe chaque nom de sortie à son type ; la tâche renvoie un dict avec ces clés :

{% raw %}
```python
from taskiq_flow import pipeline_task_multi_output

@broker.task
@pipeline_task_multi_output(outputs={"x": int, "y": int})
def split(valeur: int) -> dict[str, int]:
    return {"x": valeur // 2, "y": valeur % 2}
```
{% endraw %}
---

## Fonctions Utilitaires

### get_task_outputs(task: Callable) -> list[str]

Obtenir clés sortie déclarées pour une tâche:

{% raw %}
```python
from taskiq_flow import get_task_outputs

outputs = get_task_outputs(extract_task)
print(outputs)  # ['features']
```
{% endraw %}
### get_pipeline_metadata(task: Callable) -> dict

Get declared input dependencies:

{% raw %}
```python
from taskiq_flow import get_pipeline_metadata

meta = get_pipeline_metadata(tag_task)
print(meta["inputs"])  # ['features']
print(meta["output"])  # 'tags'
```
{% endraw %}
### is_pipeline_task(task: Callable) -> bool

Check if function is decorated with `@pipeline_task`:

{% raw %}
```python
from taskiq_flow import is_pipeline_task

if is_pipeline_task(my_function):
    print("This is a pipeline task with output declarations")
```
{% endraw %}
### DAGBuilder.from_tasks(tasks: list[Callable]) -> DAG

Build dependency map:

{% raw %}
```python
from taskiq_flow import DAGBuilder

dag = DAGBuilder.from_tasks([task_a, task_b, task_c])
deps = {n.task_name: [d.task_name for d in n.dependencies] for n in dag.nodes}
# {'task_a': [], 'task_b': ['task_a'], 'task_c': ['task_b']}
```
{% endraw %}
---

## Decorator Order

The order of decorators matters: `@broker.task` must be the outermost (applied last), `@pipeline_task` inner (applied first):

{% raw %}
```python
# CORRECT
@broker.task
@pipeline_task(output="result")
def my_task(): ...

# INCORRECT (will fail)
@pipeline_task(output="result")
@broker.task
def my_task(): ...
```
{% endraw %}
Why: `@broker.task` wraps the function; `@pipeline_task` attaches metadata to the original function. Python applies decorators bottom-to-top.
{% raw %}
```

Pourquoi: `@broker.task` enveloppe la fonction; `@pipeline_task` attache métadonnées à la fonction originale. Python applique décorateurs bas-vers-haut.

---

## Type Hints & Analyse Statique

Les type hints aident IDEs et linters à comprendre le dataflow:

```python
{% endraw %}

class AudioFeatures(TypedDict):
    duration: float
    tempo: float

@broker.task
@pipeline_task(output="features")
def extract(chemin: str) -> AudioFeatures:
    return {"duration": 180.0, "tempo": 120.0}

@broker.task
@pipeline_task(output="tags")
def tag(features: AudioFeatures) -> list[str]:  # type-safe
    return ["rapide", "électronique"]
{% raw %}
```

Utiliser `TypedDict` ou modèles Pydantic pour meilleure autocomplétion IDE et vérification mypy.

---

## Versionnage & Métadonnées

Les labels et le nom de tâche se mettent sur `@broker.task` (API taskiq : `task_name=` et labels en mots-clés) :

{% raw %}
```python
@broker.task(task_name="extract_features_v2", version="2.0.0")
@pipeline_task(output="features")
def extract(chemin: str) -> dict:
    """Extraire les caractéristiques audio (v2, estimation du tempo améliorée)."""
    ...
```
{% endraw %}
---

## Pièges Courants

| Piège | Conséquence | Correction |
|-------|-------------|------------|
| `@broker.task` manquant | Tâche non enregistrée avec broker | Ajouter décorateur |
| `output` non défini | Aucun consommateur en aval ne peut en dépendre | Toujours déclarer `output` pour tâches dataflow |
| Mismatch nom sortie | Tâche en aval ne reçoit pas entrée | S'assurer nom paramètre en aval correspond `output` amont |
| Utiliser `@pipeline_task` sur tâches SequentialPipeline | Aucun effet mais inutile | Seulement nécessaire pour DataflowPipeline |

---

## Exemple: Pipeline Dataflow Complet

```python
{% endraw %}
from taskiq_flow import DataflowPipeline, pipeline_task

broker = InMemoryBroker()

@broker.task
@pipeline_task(output="brut")
def charger(source: str) -> dict:
    return {"data": lire_fichier(source)}

@broker.task
@pipeline_task(output="propre")
def nettoyer(brut: dict) -> dict:
    return {"data": prétraiter(brut["data"])}

@broker.task
@pipeline_task(output="stats")
def analyser(propre: dict) -> dict:
    return calculer_stats(propre["data"])

# Construire
pipeline = DataflowPipeline.from_tasks(broker, [charger, nettoyer, analyser])

# Exécuter
résultats = await pipeline.kiq_dataflow(source="data.csv")
# résultats = {"brut": {...}, "propre": {...}, "stats": {...}}
{% raw %}
```

---

*Pour API tâches complète, voir [Guide des Tâches]({{ '/fr/guides/tasks/' | relative_url }}). Pour écrire décorateurs personnalisés, étendre `BaseTaskDecorator` depuis `taskiq_flow.decorators`.*

{% endraw %}
