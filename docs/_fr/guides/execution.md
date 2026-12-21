---
title: Guide d'Exécution des Pipelines
nav_order: 22
---
# Guide d'Exécution des Pipelines

**Comprendre les modèles d'exécution, les modes et la gestion des résultats**

> **Version** : {{ site.version }} | **S'applique à** : SequentialPipeline, DataflowPipeline, MapReduce | **Voir aussi** : [Guide Dataflow]({{ '/fr/guides/dataflow/' | relative_url }})

---

## Aperçu

Ce guide couvre l'exécution des pipelines par Taskiq-Flow, la gestion de la concurrence, la gestion des erreurs et le renvoi des résultats.

---

## 1. Modèles d'Exécution

### 1.1. Exécution Séquentielle (Pipeline Classique)

Le `Pipeline` classique exécute les étapes une après l'autre en chaîne linéaire :

```python
pipeline = Pipeline(broker).call_next(task1).call_next(task2).call_next(task3)
# Ordre d'exécution : task1 → task2 → task3 (synchroniquement)
```

**Caractéristiques**：
- Chaque étape attend que la précédente se termine
- Les résultats passent directement d'une étape à la suivante
- Ordre d'exécution prévisible et déterministe
- Adapté aux workflows linéaires

### 1.2. Exécution Parallèle (Dataflow & Map)

`DataflowPipeline` parallélise automatiquement les tâches indépendantes：

```python
@broker.task
@pipeline_task(output="features")
def extract(tracks): ...

@broker.task
@pipeline_task(output="tags")
def tag(features): ...  # Exécuté après extract

@broker.task
@pipeline_task(output="embedding")
def embed(features): ...  # Aussi après extract, parallèle à tag

pipeline = DataflowPipeline.from_tasks(broker, [extract, tag, embed])
# DAG: extract → (tag et embed en parallèle)
```

**Caractéristiques**：
- Les tâches sans dépendances non satisfaites s'exécutent concurremment
- Le DAG détermine l'ordre d'exécution
- Débit maximal pour les opérations indépendantes
- Contrôlé par le paramètre `max_parallel` sur `.map()` et `.reduce()`

### 1.3. Parallélisme Map-Reduce

L'utilitaire `MapReduce` traite explicitement les éléments en parallèle：

```python
from taskiq_flow import MapReduce

# Traiter 100 éléments avec max 10 workers concurrents
result = await MapReduce.map(
    broker,
    process_item,
    items=items_list,
    output="processed",
    max_parallel=10  # contrôle le niveau de concurrence
)
```

**Contrôle de parallélisme**：
- `max_parallel=None` → concurrence illimitée (à utiliser avec précaution)
- `max_parallel=1` → exécution séquentielle
- Recommandé : `max_parallel = nombre_de_coeurs_CPU * 2` pour les tâches liées au CPU

---

## 2. Démarrer un Pipeline

Plusieurs façons de lancer l'exécution d'un pipeline：

### 2.1. `pipeline.kiq(...)` — Fire and Forget

Retourne une `Task` immédiatement ; vous devez attendre les résultats manuellement：

```python
task = await pipeline.kiq(entrée_initiale)
# Faire d'autres choses...
result = await task.wait_result()  # bloque jusqu'à la fin
```

Utiliser quand：
- Vous avez besoin de l'ID de tâche pour des vérifications ultérieures
- Vous voulez démarrer plusieurs pipelines concurremment
- Vous construisez un système de file d'attente de tâches

### 2.2. `pipeline.kiq_dataflow(...)` — Convenance Dataflow

Identique à `kiq()` mais spécifique aux DataflowPipeline, avec une sémantique plus claire：

```python
results = await pipeline.kiq_dataflow(track_paths=["a.mp3", "b.mp3"])
# Retourne : dict mappant les noms de sortie vers les valeurs
```

### 2.3. `pipeline.kiq_map_reduce(...)` — Raccourci Map-Reduce

Combine map et reduce en un seul appel：

```python
final = await pipeline.kiq_map_reduce(
    items=items,
    map_output="processed",
    reduce_output="final"
)
```

---

## 3. Attente des Résultats

### 3.1. Attente Bloquante

```python
task = await pipeline.kiq(données)
result = await task.wait_result()  # bloque
print(result.return_value)
```

**Options**：
- `wait_result(timeout=30)` — timeout en secondes (lève `asyncio.TimeoutError`)
- `wait_result(raise_on_error=True)` — re-lance les exceptions des tâches

### 3.2. Interrogation du Statut (Polling)

```python
task = await pipeline.kiq(données)

# Vérifier périodiquement sans bloquer
while not task.is_finished:
    await asyncio.sleep(0.5)
    statut = await task.get_status()
    print(f"Statut: {statut}")
```

Utile pour les barres de progression ou applications interactives.

### 3.3. Récupération par ID de Tâche (Distribué)

Si vous n'avez que l'ID de tâche (depuis un autre processus)：

```python
from taskiq import Task
task = Task(task_id="abc123", broker=broker)
result = await task.wait_result()
```

---

## 4. Gestion des Erreurs

### 4.1. Erreurs au Niveau Tâche

Quand une tâche échoue, le pipeline :

- **S'arrête immédiatement** (par défaut) — les tâches restantes sont annulées
- **Continue** si configuré avec des politiques de gestion d'erreurs

```python
pipeline = Pipeline(broker)

# Continuer quand une étape échoue (par défaut fail_fast=True)
pipeline.with_options(fail_fast=False, continue_on_error=True)

# Les retries se déclarent sur la tâche (voir Guide Retry)
@broker.task
@pipeline_task(output="data", retries=3, retry_delay=5.0, retry_backoff=2.0)
async def fetch(url: str) -> dict: ...
```

### 4.2. Erreurs au Niveau Pipeline

Le pipeline entier peut échouer si：

- Une tâche critique (sans consommateurs) échoue
- Une tâche dépasse son timeout
- Le broker devient indisponible

Gérer les erreurs de pipeline avec try/except：

```python
from taskiq_flow import PipelineError

try:
    result = await pipeline.kiq(données)
    sortie = await result.wait_result()
except PipelineError as exc:
    print(f"Pipeline échoué: {exc}")
```

### 4.3. Résultats Partiels en Cas d'Échec

Il n'existe pas d'objet de résultats partiels. Pour garder les sorties des
étapes réussies, exécutez avec `continue_on_error=True` et lisez le résultat de chaque tâche
dans votre result backend. Le statut de suivi (`PipelineStatusInfo.steps`)
indique quelles étapes ont réussi ou échoué, pas leurs valeurs.

---

## 5. Timeouts

Les timeouts se règlent par tâche, avec le label taskiq `timeout` :

```python
@broker.task(timeout=30)
async def slow_task(): ...
```

Au-delà du timeout, le worker annule la tâche et enregistre une
`TimeoutError` ; l'étape compte alors comme échouée.

---

## 6. Contexte d'Exécution

taskiq-flow n'injecte pas d'objet contexte dans les tâches. Utilisez le `Context` de taskiq :
l'état du pipeline voyage dans les labels du message.

```python
from taskiq import Context, TaskiqDepends

@broker.task
async def my_task(data: str, context: Context = TaskiqDepends()) -> str:
    labels = context.message.labels
    print("Task ID :", context.message.task_id)
    print("Étape :", labels.get("_pipe_current_step"))
    print("Pipeline ID :", labels.get("_pipe_id"))  # présent seulement si le tracking est activé
    return data.upper()
```

Les noms de labels sont internes (`taskiq_flow.constants`) et peuvent changer.

Pour lire le résultat d'une tâche précédente par son id, utilisez `PipelineContext` :

```python
from taskiq_flow.utils import PipelineContext

value = await PipelineContext(broker).get_result(task_id)  # RuntimeError si absent ou en échec
```

---

## 7. Moteurs d'Exécution Personnalisés (Avancé)

Pour un contrôle de bas niveau, utilisez `ExecutionEngine` directement：

```python
from taskiq_flow import ExecutionEngine, DAGBuilder
from taskiq_flow.dataflow import DataflowRegistry

# Construire le registry manuellement
registry = DataflowRegistry()
registry.register_task(load, output="raw", inputs=[])
registry.register_task(process, output="clean", inputs=["raw"])
registry.register_task(save, output="saved", inputs=["clean"])

# Construire le DAG
dag = registry.build_dag()

# Créer le moteur d'exécution
engine = ExecutionEngine(broker, dag)

# Exécuter avec des entrées personnalisées
résultats = await engine.execute(inputs={"source_file": "data.csv"})
print(résultats)  # {"raw": ..., "clean": ..., "saved": ...}
```

**Quand utiliser ExecutionEngine**：
- Construire des pipelines dynamiques à l'exécution
- Ordonnancement/logique personnalisée hors de l'abstraction Pipeline
- Inspecter la structure du DAG avant exécution
- Intégration avec des gestionnaires de workflow externes

---

## 8. Formes des Résultats

Les différents types de pipelines renvoient des structures de résultats différentes：

### 8.1. Résultats de Pipeline Séquentiel

```python
task = await pipeline.kiq(entrée)
result = await task.wait_result()

# result.return_value est la sortie finale après toutes les étapes
# Exemple: [3, 3, 3, 3] depuis notre pipeline quickstart
```

### 8.2. Résultats de Pipeline Dataflow

```python
result = await pipeline.kiq_dataflow(données)

# Retourne un dict mappant chaque nom de sortie vers sa valeur
{
  "features": {...},
  "tags": [...],
  "embedding": [...]
}
```

### 8.3. Résultats MapReduce

```python
mappé = await MapReduce.map(...)
print(mappé.return_value)      # Liste des résultats mappés

réduit = await MapReduce.reduce(...)
print(réduit.return_value)     # Résultat final agrégé
```

---

## 9. Inspection de l'État du Pipeline

Interroger le statut du pipeline pendant ou après exécution：

```python
from taskiq_flow import PipelineTrackingManager

tracking = PipelineTrackingManager().with_auto_storage(broker)
pipeline = Pipeline(broker).with_tracking(tracking)

task = await pipeline.kiq(données)

# Obtenir le statut détaillé
statut = await tracking.get_status(pipeline.pipeline_id)
print(f"Statut: {statut.statut}")        # EN_ATTENTE, EN_COURSE, TERMINÉ, ÉCHOUÉ
print(f"Étapes: {len(statut.étapes)}")     # Nombre d'étapes complétées
print(f"Démarré: {statut.démarré_à}")
print(f"Terminé: {statut.terminé_à}")

# Obtenir l'historique étape par étape
for étape in statut.étapes:
    print(f"  {étape.nom}: {étape.statut} ({étape.durée_ms}ms)")
```

**Valeurs de statut**：

| Statut | Signification |
|--------|---------------|
| `EN_ATTENTE` | Pipeline en file, pas encore démarré |
| `EN_COURSE` | En cours d'exécution |
| `TERMINÉ` | Terminé avec succès |
| `ÉCHOUÉ` | Terminé avec erreur |
| `ANNULÉ` | Annulé manuellement |

Voir [Guide de Suivi]({{ '/fr/guides/tracking/' | relative_url }}) pour le monitoring avancé.

---

## 10. Débogage de l'Exécution

### 10.1. Activer les Logs

```python
import logging
logging.basicConfig(level=logging.DEBUG)

# Ou configurer des loggers spécifiques
logger = logging.getLogger("taskiq_flow")
logger.setLevel(logging.DEBUG)
```

### 10.2. Afficher le DAG Avant Exécution

```python
pipeline.print_dag()
# Montre les niveaux d'exécution et les dépendances
```

### 10.3. Inspecter les Arguments des Tâches

```python
from taskiq import Context, TaskiqDepends

@broker.task
async def debug_task(data, context: Context = TaskiqDepends()):
    print(f"Reçu : {data}")
    print(f"Labels : {context.message.labels}")
    return data
```

### 10.4. Middleware de Traçage

Tout middleware taskiq voit chaque étape. `PipelineMiddleware` pilote lui-même le pipeline : ajoutez un middleware séparé plutôt que d'en hériter.

```python
from taskiq import TaskiqMessage, TaskiqMiddleware, TaskiqResult

class DebugMiddleware(TaskiqMiddleware):
    async def post_execute(self, message: TaskiqMessage, result: TaskiqResult) -> None:
        print(f"Tâche {message.task_id} ({message.task_name}) -> {result.return_value!r}")

broker.add_middlewares(DebugMiddleware())
```

---

## 11. Considérations de Performance

### 11.1. Limites de Concurrence

taskiq-flow n'a pas de limite globale. Les limites qui existent :

```python
# DataflowPipeline / ExecutionEngine : tâches simultanées dans une exécution
pipeline = DataflowPipeline.from_tasks(broker, tasks).with_options(max_parallel=20)

# MapReduce : éléments traités en même temps
result = await MapReduce.map(broker, process_item, items, output="out", max_parallel=8)
```

Le `Pipeline` séquentiel ignore `max_parallel`. Côté worker, `taskiq worker --max-async-tasks N`
limite le nombre de tâches exécutées simultanément par un worker.

### 11.2. Parallélisme Sélectif

Toutes les tâches ne profitent pas du parallélisme :

- Tâches CPU : gain jusqu'au nombre de cœurs
- Tâches I/O : supportent un parallélisme plus élevé
- Petites tâches rapides : le surcoût peut dépasser le gain

Mesurez avec quelques valeurs de `max_parallel` avant de choisir.

### 11.3. Empreinte Mémoire

L'exécution parallèle charge plus de données en mémoire：

```python
# Traiter les grands jeux de données par morceaux
morceaux = diviser_en_morceaux(grande_liste, taille_morceau=100)
for morceau in morceaux:
    résultats = await pipeline.kiq_dataflow(morceau)
    # traiter les résultats avant le morceau suivant
```

Voir [Guide de Performance]({{ '/fr/guides/performance/' | relative_url }}) pour des stratégies d'optimisation détaillées.

---

## 12. Pièges Courants

| Problème | Cause | Solution |
|---------|--------|----------|
| Tâches exécutées séquentiellement | `max_parallel=1` ou type de pipeline séquentiel | Utiliser DataflowPipeline ou augmenter le parallélisme |
| `wait_result()` reste bloqué indéfiniment | Broker non partagé, résultats perdus | Utiliser un broker persistant (Redis) avec backend de résultats |
| Tâches reçoivent de mauvaises entrées | Nommage incorrect des paramètres | S'assurer que `@pipeline_task(output=...)` correspond aux noms de paramètres en aval |
| Résultats dans le désordre | Tâches dataflow finissant à des moments différents | Le dict des résultats préserve les noms de sortie, pas l'ordre d'exécution |
| Explosion mémoire | Parallélisme illimité | Définir `max_parallel` ou traiter par lots |
| Deadlock détecté | Dépendance circulaire ou entrée externe manquante | Vérifier le graphe de flux de données pour les cycles ; fournir toutes les entrées externes |
| `kiq_dataflow()` lève "No DAG built" | Aucune tâche ajoutée au pipeline | Utiliser `DataflowPipeline.from_tasks()` ou `add_dataflow_task()` |
| Résultats partiels uniquement | `continue_on_error=True` avec des tâches échouées | Vérifier `PipelineErrorAggregator` ou le rapport d'exécution |

---

## 13. Résumé

| Fonctionnalité | Pipeline Séquentiel | DataflowPipeline | MapReduce |
|----------------|--------------------|------------------|-----------|
| **Exécution** | Chaîne linéaire | DAG automatique | Map parallèle + reduce |
| **Parallélisme** | Aucun (sauf `.group()`) | Automatique (tâches indépendantes) | Explicitement par appel map |
| **Contrôle** | Enchaînement manuel | Dépendances déclaratives | Orienté traitement par lots |
| **Idéal pour** | Workflows linéaires simples | Workflows complexes ramifiés | Transformation de données en masse |

---

## Prochaines Étapes

- **[Guide des Pipelines]({{ '/fr/guides/pipelines/' | relative_url }})** — Choisir entre types de pipelines et motifs
- **[Guide Dataflow]({{ '/fr/guides/dataflow/' | relative_url }})** — Guide complet sur les pipelines dataflow, DAGs et décorateurs
- **[Guide de Suivi]({{ '/fr/guides/tracking/' | relative_url }})** — Surveillance du statut et historique des pipelines
- **[Guide de Performance]({{ '/fr/guides/performance/' | relative_url }})** — Réglage pour vitesse et ressources

---

*Comprendre l'exécution est essentiel pour construire des pipelines fiables. Découvrez les [Pipelines Dataflow]({{ '/fr/guides/dataflow/' | relative_url }}) pour des workflows complexes.*
