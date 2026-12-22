---
title: 'Exemple: nicegui_dag_demo.py'
nav_order: 48
color_scheme: dark
---
# Exemple: nicegui_dag_demo.py

**Vue en direct d'un DAG avec NiceGUI : un faux pipeline e-commerce exécuté en boucle**

> **Version** : {{ site.version }} | **Fichier** : `examples/nicegui_dag_demo.py`

---

## Aperçu

Cet exemple construit le DAG d'un faux pipeline d'analyse e-commerce avec
`DataflowPipeline`, puis l'affiche dans une page web NiceGUI avec les composants
de `taskiq_flow.integration.nicegui`. Une exécution simulée fait progresser les
statuts des tâches en boucle : on voit le diagramme, le tableau et la barre de
progression se mettre à jour en direct.

Aucune tâche n'est réellement exécutée : les statuts sont simulés. Branchez la
même page sur de vrais statuts (stockage de tracking, hooks...) via
`status_source`.

![Vue en direct d'un DAG avec NiceGUI]({{ '/assets/nicegui-demo.png' | relative_url }})

---

## Ce Que Cet Exemple Montre

- Un DAG de 9 tâches avec des branches parallèles, déclaré avec `@pipeline_task`
- `DataflowPipeline.from_tasks()` pour construire le DAG sans l'exécuter
- `LiveDAGPreview` qui rafraîchit le diagramme et le tableau depuis une source de statuts
- Les statuts en couleurs : pending, running, completed, failed, skipped
- Une barre de progression, le chemin critique et les groupes parallèles du DAG

---

## Parcours Du Code

### 1. Le pipeline

Chaque tâche déclare les données qu'elle lit (`inputs`) et celle qu'elle produit
(`output`). Les corps renvoient des données factices : seuls les entrées et
sorties dessinent le DAG.

```python
@broker.task
@pipeline_task(output="orders", inputs=["source"])
async def fetch_orders(source: str) -> list[dict[str, Any]]:
    return [{"id": i, "customer": i % 7, "amount": 20 + i} for i in range(50)]


@broker.task
@pipeline_task(output="enriched_orders", inputs=["valid_orders", "customers"])
async def join_customers(valid_orders, customers): ...
```

Le DAG complet, sur 5 niveaux :

```
source ─┬─ fetch_orders ── clean_orders ──┐
        ├─ fetch_customers ───────────────┴─ join_customers ─┬─ revenue_report ─┬─ publish_dashboard ── dashboard
        └─ fetch_products ── compute_prices ─────────────────│──────────────────┘
                                                             └─ churn_model ─────┘
```

### 2. Construction du DAG (sans exécution)

```python
pipeline = DataflowPipeline.from_tasks(broker, TASKS)
pipeline._build_dataflow_dag()
dag = pipeline._dag
```

> **Note** : `_build_dataflow_dag()` est interne. Pour une API publique,
> construisez le DAG avec `DataflowRegistry` (voir
> l'[exemple Registry Discovery]({{ '/fr/examples/registry-discovery/' | relative_url }})).

### 3. Exécutions simulées

`simulate_runs()` parcourt les niveaux dans l'ordre. Les tâches d'un niveau
tournent ensemble pendant 1 à 3 secondes, puis finissent `completed`, ou
`failed` 8 % du temps (`FAIL_RATE`). Une tâche dont les dépendances n'ont pas
toutes réussi passe `skipped`. Après une pause, le run suivant démarre.

```python
async def run_task(node):
    statuses[name] = "running"
    await asyncio.sleep(rng.uniform(*TASK_SECONDS))
    statuses[name] = "failed" if rng.random() < FAIL_RATE else "completed"
```

### 4. La page en direct

```python
preview = LiveDAGPreview(update_interval=0.5, status_source=lambda: dict(statuses))
preview.dag = dag

with ui.card():
    progress = ui.linear_progress(value=0)
    preview.render_mermaid()        # diagramme de flux, coloré par statut
with ui.card():
    preview.render_table()          # une ligne par tâche, badges de statut
with ui.card():
    preview.render_critical_path()  # plus longue chaîne de dépendances
with ui.card():
    preview.render_parallel_groups()

preview.start(dag)                  # rafraîchit toutes les 0,5 s depuis status_source
```

Le viewer ne redessine que lorsqu'un statut change. Un clic sur une tâche du
diagramme affiche ses entrées, sa sortie et son statut.

---

## Composants NiceGUI

`taskiq_flow.integration.nicegui` (extra : `pip install "taskiq-flow[nicegui]"`)
fournit des composants prêts à l'emploi, à appeler dans une `@ui.page` :

| Composant | Ce qu'il affiche |
|-----------|------------------|
| `view_dag(dag, interactive=True)` | Diagramme + tableau de détails en un appel ; renvoie le `DAGViewer` |
| `DAGViewer(dag).render_mermaid()` | Diagramme de flux : noms courts, données sur les flèches, entrées et résultats en pastilles |
| `DAGViewer.render_table()` | Tableau des tâches avec badges de statut colorés |
| `DAGViewer.render_graph()` | Graphe zoomable (ECharts), une colonne par niveau ; `render_with_cytoscape()` en est un alias |
| `DAGViewer.render_critical_path()` / `render_parallel_groups()` | Plus longue chaîne de dépendances / tâches exécutables ensemble |
| `DAGViewer.set_status_data({"tache": "running"})` | Colore les tâches : pending, running, completed, failed, skipped |
| `LiveDAGPreview(update_interval=1.0, status_source=fn).start(dag)` | Même vue, rafraîchie par un timer depuis `status_source` (sync ou async) |

---

## Lancer la Démo

```bash
pip install "taskiq-flow[nicegui]"
python examples/nicegui_dag_demo.py
```

Le script construit le DAG, démarre NiceGUI et ouvre `http://127.0.0.1:8080`
dans votre navigateur. Arrêtez-le avec Ctrl+C.

**Console** :
```
=== Taskiq-Flow NiceGUI DAG Visualization Demo ===
DAG has 9 nodes and 9 edges
Open http://127.0.0.1:8080 to watch the simulated runs
```

**Navigateur** : le titre du pipeline et sa taille (9 tâches · 9 dépendances ·
5 niveaux), puis le numéro du run et une barre de progression au-dessus du
diagramme. En dessous viennent le tableau des tâches, le chemin critique et les
groupes parallèles. Les tâches passent en bleu pendant l'exécution, en vert une
fois terminées, en rouge en cas d'échec et en jaune quand elles sont sautées.

Réglez la simulation avec `FAIL_RATE`, `TASK_SECONDS` et `PAUSE_BETWEEN_RUNS`
en haut du fichier.

---

## Points Clés

- **Un DAG, plusieurs vues** : le diagramme, le tableau, le graphe et les
  statistiques viennent tous du même `DAGViewer`.
- **Le direct par interrogation** : `LiveDAGPreview` appelle `status_source`
  sur un timer. Renvoyez `{nom_de_tâche: statut}` depuis n'importe quelle
  source : stockage de tracking, hooks, cache.
- **`ui.run()` doit tourner sous `if __name__ in {"__main__", "__mp_main__"}`** :
  NiceGUI réimporte le script dans son processus serveur.

| Outil | Usage |
|-------|-------|
| `MermaidGenerator` | Diagrammes statiques (docs, wikis, README) |
| `DAGVisualizer` | Analyse NetworkX, exports JSON/DOT/Cytoscape |
| `DAGViewer` / `LiveDAGPreview` (NiceGUI) | Pages web avec statuts colorés en direct |

---

## Chemin d'Apprentissage

Après cet exemple :

1. **[Démonstration Visualisation DAG]({{ '/fr/examples/dag-visualization-demo/' | relative_url }})** — Réseau critique, exports multi-formats NetworkX
2. **[Guide Dataflow]({{ '/fr/guides/dataflow/' | relative_url }})** — Construction et inspection du DAG
3. **[Pipeline Audio Dataflow]({{ '/fr/examples/dataflow-audio-pipeline/' | relative_url }})** — Pipeline audio complet avec parallélisme
4. **[Guide des Pipelines]({{ '/fr/guides/pipelines/' | relative_url }})** — Tous les types et patterns de pipelines

---

*Cet exemple montre comment combiner Taskiq-Flow avec NiceGUI pour une vue en direct d'un pipeline.*
