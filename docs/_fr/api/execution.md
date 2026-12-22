---
permalink: /fr/api/execution/
title: 'Référence API: Moteur d''Exécution'
nav_order: 32
color_scheme: dark
---
# Référence API: Moteur d'Exécution

**ExecutionEngine, DAG, utilitaires map-reduce, et gestion d'erreurs**

> **Version** : {{ site.version }} | **Module** : `taskiq_flow.execution_engine`, `taskiq_flow.dataflow.dag`, `taskiq_flow.map_reduce`

---

## ExecutionEngine

Moteur bas niveau qui exécute un DAG directement, sans l'abstraction Pipeline.

```python
from taskiq_flow import DataflowRegistry, ExecutionEngine

registry = DataflowRegistry()
registry.register_external_input("source")  # sinon build_dag() lève ValueError
registry.register_task(load, output="raw", inputs=["source"])
registry.register_task(process, output="clean", inputs=["raw"])
registry.register_task(save, output="saved", inputs=["clean"])

dag = registry.build_dag()

engine = ExecutionEngine(broker, dag, registry=registry)
results = await engine.execute({"source": "data.csv"})
# results : sorties produites, indexées par nom ("raw", "clean", "saved")
```

**Constructeur** (paramètres principaux) :

```python
ExecutionEngine(
    broker,
    dag,
    registry=None,
    fail_fast=True,
    continue_on_error=False,
    skip_failed=False,
    max_parallel=None,
    error_mode=None,
    error_callback=None,
    resource_aware=False,        # expérimental
    resource_profiles=None,
    adaptive_parallelism=False,
    scheduling=None,
)
```

**Méthodes** :

| Méthode | Description |
|---------|-------------|
| `await execute(inputs: dict, pipeline_id: str \| None = None) -> dict` | Exécute le DAG ; renvoie toutes les sorties produites, indexées par nom |
| `get_execution_report() -> dict` | Compteurs du dernier run : `total_tasks`, `completed`, `failed`, ... |

Il n'y a ni `execute_async`, ni `cancel`, ni callback `on_step_complete`. Pour suivre la progression,
utilisez les hooks ([API WebSocket]({{ '/fr/api/websocket/' | relative_url }})) ou le tracking.

---

## DAG (Directed Acyclic Graph)

Dataclass qui contient le graphe d'exécution. On l'obtient en général via `registry.build_dag()` ou
`DAGBuilder.from_tasks(...)` plutôt qu'à la main.

```python
from taskiq_flow.dataflow import DAG, DAGNode

dag = DAG()
a, b = DAGNode(task=load), DAGNode(task=process)
dag.add_node(a)
dag.add_node(b)
dag.add_edge(a, b)       # b dépend de a
dag.compute_levels()
```

**Champs** : `nodes: list[DAGNode]`, `edges: list[tuple[DAGNode, DAGNode]]`, `levels: list[list[DAGNode]]`.

**Méthodes** :

| Méthode | Description |
|---------|-------------|
| `add_node(node)` | Ajoute un nœud |
| `add_edge(from_node, to_node)` | Ajoute une dépendance |
| `get_node_by_task(task)` | Trouve le nœud d'une tâche |
| `topological_sort() -> list[DAGNode]` | Ordre d'exécution (lève une erreur en cas de cycle) |
| `compute_levels()` | Remplit `levels` (nœuds exécutables en parallèle) |
| `get_ready_tasks(completed: set[DAGNode]) -> list[DAGNode]` | Nœuds dont les dépendances sont terminées |

La validation et l'affichage sont ailleurs : `DAGBuilder.validate_dag(dag)` et
`DAGVisualizer.print_ascii(dag)`.

---

## DAGNode

Une tâche du DAG. Ses entrées et sa sortie viennent des métadonnées de la tâche (`@pipeline_task` ou registry), pas du nœud.

| Champ | Type | Description |
|-------|------|-------------|
| `task` | `Any` | La tâche taskiq |
| `dependencies` | `list[DAGNode]` | Nœuds dont ce nœud dépend |
| `dependents` | `list[DAGNode]` | Nœuds qui dépendent de celui-ci |
| `level` | `int` | Niveau topologique (0 = aucune dépendance) |
| `task_name` | `str` (propriété) | Nom de la tâche |

---

## DAGBuilder

Helpers statiques qui construisent un DAG à partir de fonctions `@pipeline_task` (pas d'instance, pas de `add_task`).

```python
from taskiq_flow import DAGBuilder, pipeline_task

@pipeline_task(output="raw")
async def load() -> list: ...

@pipeline_task(output="clean", inputs=["raw"])
async def process(raw: list) -> list: ...

dag = DAGBuilder.from_tasks([load, process])

# Lève ValueError en cas de cycle ou d'entrée manquante (from_tasks l'appelle déjà)
DAGBuilder.validate_dag(dag)

# Liste les entrées qu'aucune tâche ne produit
missing = DAGBuilder.analyze_missing_dependencies([process], registry)
```

---

## MapReduce

Helpers statiques pour map et reduce en parallèle. Ils renvoient des valeurs, pas des tâches.

### MapReduce.map

```python
from taskiq_flow import MapReduce
from taskiq_flow.map_reduce import ChunkConfig

result = await MapReduce.map(
    broker,
    task,                      # tâche taskiq appliquée à chaque élément
    items,                     # liste
    output="mapped",           # obligatoire
    param_name=None,           # nom du kwarg qui reçoit l'élément
    max_parallel=None,
    chunk_config=None,         # ChunkConfig(chunk_size=100, ...)
    progress_callback=None,    # callable(done, total)
)
# result : MapResult avec .results, .errors, .items_processed, .duration, .success_rate
```

`MapReduce.map_sweep(broker, task, param_values: dict[str, list], output, max_parallel=None)` exécute la tâche sur le produit cartésien des valeurs.

### MapReduce.reduce

```python
total = await MapReduce.reduce(
    broker,
    task,                # tâche de réduction
    inputs,              # liste de valeurs (ex. result.results)
    output="reduced",    # obligatoire
    initial=None,
    chunk_size=None,     # réduction par chunks pour les grandes listes
)
# total : la valeur réduite
```

### MapReduce.map_reduce (combiné)

```python
final = await MapReduce.map_reduce(
    broker,
    map_task,
    reduce_task,          # deuxième argument, avant items
    items,
    map_output="mapped",
    reduce_output="reduced",
    map_param_name=None,
    max_parallel=10,
    reduce_chunk_size=None,
)
```

---

## DataflowRegistry (Avancé)

Enregistrement manuel des tâches pour construire un pipeline dynamiquement.

```python
from taskiq_flow import DataflowRegistry, ExecutionEngine

registry = DataflowRegistry()
registry.register_external_input("audio_files")
registry.register_task(extract, output="features", inputs=["audio_files"])
registry.register_task(tag, output="tags", inputs=["features"])

print("Sorties :", registry.get_outputs())
print("Entrées externes :", registry.get_external_inputs())

dag = registry.build_dag()
engine = ExecutionEngine(broker, dag, registry=registry)
results = await engine.execute({"audio_files": files})
```

**Méthodes** :

| Méthode | Description |
|---------|-------------|
| `register_task(task, output, inputs=None, **metadata)` | Déclare ce qu'une tâche produit et consomme |
| `register_external_input(name)` | Déclare une entrée fournie à l'exécution |
| `get_tasks()` | Tâches enregistrées |
| `get_task_metadata(task)` | Métadonnées d'une tâche |
| `get_outputs()` / `get_external_inputs()` | Noms des sorties / des entrées externes |
| `get_producer(name)` / `get_consumers(name)` | Tâche productrice / tâches consommatrices d'une donnée |
| `build_dag()` | Construit le DAG ; lève `ValueError` si un producteur manque ou en cas de cycle |
| `clear()` | Vide tout |

---

## Notes de Version

- `DAG` et `DAGNode` sont utilisés en interne par DataflowPipeline

---

## Prochaines Étapes

- **[API Suivi]({{ '/fr/api/tracking/' | relative_url }})** — Surveiller l'exécution avec PipelineTrackingManager
- **[API WebSocket]({{ '/fr/api/websocket/' | relative_url }})** — HookManager et système d'événements
- **[API Core]({{ '/fr/api/core/' | relative_url }})** — Référence Pipeline et middleware
- **[Exemple Pipeline Audio Dataflow]({{ '/fr/examples/dataflow-audio-pipeline/' | relative_url }})** — Voir ExecutionEngine utilisé dans un pipeline DAG réel
- **[Exemple Découverte Registry]({{ '/fr/examples/registry-discovery/' | relative_url }})** — Construction manuelle de DAG et utilisation d'ExecutionEngine

---

*Pour cas avancés uniquement. 95% des utilisateurs devraient se contenter des abstractions Pipeline et DataflowPipeline.*
