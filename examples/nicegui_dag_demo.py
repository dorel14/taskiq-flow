"""
Démonstration NiceGUI de visualisation de DAG pour Taskiq-Flow.

Construit le DAG d'un pipeline e-commerce fictif (9 tâches, branches
parallèles) avec DataflowPipeline, puis l'affiche dans NiceGUI avec les
composants de ``taskiq_flow.integration.nicegui`` pendant qu'une exécution
simulée fait progresser les statuts en boucle : en cours, terminé, et de temps
en temps un échec qui fait sauter les tâches en aval.

Aucune tâche n'est réellement exécutée : les statuts sont simulés.

Permissions d'exécution :
    - Dépendances : pip install "taskiq-flow[nicegui]"
    - Lancement   : python examples/nicegui_dag_demo.py
      puis ouvrir http://127.0.0.1:8080

Auteur: SoniqueBay Team
Version: 1.4.0
"""

import asyncio
import logging
import random
from typing import Any

from taskiq import InMemoryBroker

from taskiq_flow import DataflowPipeline, pipeline_task
from taskiq_flow.visualization.mermaid import MermaidGenerator

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

broker = InMemoryBroker(await_inplace=True)

#: Chance for a simulated task to fail (its downstream tasks are then skipped)
FAIL_RATE = 0.08
#: Seconds a simulated task runs, and the pause between two runs
TASK_SECONDS = (1.0, 3.0)
PAUSE_BETWEEN_RUNS = 4.0


# --- A fake e-commerce analytics pipeline ------------------------------------
# The bodies return fake data; only their inputs/outputs matter for the DAG.


@broker.task
@pipeline_task(output="orders", inputs=["source"])
async def fetch_orders(source: str) -> list[dict[str, Any]]:
    """Fetch raw orders."""
    return [{"id": i, "customer": i % 7, "amount": 20 + i} for i in range(50)]


@broker.task
@pipeline_task(output="customers", inputs=["source"])
async def fetch_customers(source: str) -> list[dict[str, Any]]:
    """Fetch customer records."""
    return [{"id": i, "segment": "pro" if i % 2 else "retail"} for i in range(7)]


@broker.task
@pipeline_task(output="products", inputs=["source"])
async def fetch_products(source: str) -> list[dict[str, Any]]:
    """Fetch the product catalogue."""
    return [{"sku": f"P{i}", "price": 9.9 + i} for i in range(12)]


@broker.task
@pipeline_task(output="valid_orders", inputs=["orders"])
async def clean_orders(orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Drop invalid orders."""
    return [o for o in orders if o["amount"] > 0]


@broker.task
@pipeline_task(output="enriched_orders", inputs=["valid_orders", "customers"])
async def join_customers(
    valid_orders: list[dict[str, Any]],
    customers: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Attach the customer segment to each order."""
    segments = {c["id"]: c["segment"] for c in customers}
    return [{**o, "segment": segments[o["customer"]]} for o in valid_orders]


@broker.task
@pipeline_task(output="price_index", inputs=["products"])
async def compute_prices(products: list[dict[str, Any]]) -> dict[str, float]:
    """Index product prices."""
    return {p["sku"]: p["price"] for p in products}


@broker.task
@pipeline_task(output="revenue", inputs=["enriched_orders", "price_index"])
async def revenue_report(
    enriched_orders: list[dict[str, Any]],
    price_index: dict[str, float],
) -> dict[str, float]:
    """Revenue per customer segment."""
    report: dict[str, float] = {}
    for order in enriched_orders:
        report[order["segment"]] = report.get(order["segment"], 0) + order["amount"]
    return report


@broker.task
@pipeline_task(output="churn_scores", inputs=["enriched_orders"])
async def churn_model(enriched_orders: list[dict[str, Any]]) -> dict[int, float]:
    """Score churn risk per customer."""
    return {o["customer"]: random.random() for o in enriched_orders}  # noqa: S311


@broker.task
@pipeline_task(output="dashboard", inputs=["revenue", "churn_scores"])
async def publish_dashboard(
    revenue: dict[str, float],
    churn_scores: dict[int, float],
) -> dict[str, Any]:
    """Publish the KPI dashboard."""
    return {"revenue": revenue, "at_risk": sum(s > 0.8 for s in churn_scores.values())}


TASKS = [
    fetch_orders,
    fetch_customers,
    fetch_products,
    clean_orders,
    join_customers,
    compute_prices,
    revenue_report,
    churn_model,
    publish_dashboard,
]

# Filled by main(), read by the NiceGUI page and the simulation
dag_global: Any = None
mermaid_diagram_global = ""
statuses: dict[str, str] = {}
run_state: dict[str, Any] = {"run": 0, "phase": "starting"}


async def main() -> None:
    """Build the DAG (no task is executed) and log its Mermaid code."""
    logger.info("=== Taskiq-Flow NiceGUI DAG Visualization Demo ===")
    pipeline = DataflowPipeline.from_tasks(broker, TASKS)  # type: ignore[arg-type]
    pipeline.pipeline_id = "ecommerce_analytics"
    pipeline._build_dataflow_dag()
    dag = pipeline._dag
    if dag is None:
        logger.error("Failed to build DAG")
        return

    global dag_global, mermaid_diagram_global  # noqa: PLW0603
    dag_global = dag
    mermaid_diagram_global = MermaidGenerator(dag).to_mermaid_with_styling()
    logger.info("DAG has %d nodes and %d edges", len(dag.nodes), len(dag.edges))
    logger.info("Open http://127.0.0.1:8080 to watch the simulated runs")


async def simulate_runs() -> None:
    """
    Make the statuses progress forever, like a real run would.

    Levels run one after the other; the tasks of a level run together for a
    random time. A failed task makes the tasks that depend on it skipped.
    """
    rng = random.Random()  # noqa: S311 - fake data
    by_level: dict[int, list[Any]] = {}
    for node in dag_global.nodes:
        by_level.setdefault(node.level, []).append(node)

    async def run_task(node: Any) -> None:
        name = node.task.task_name
        statuses[name] = "running"
        await asyncio.sleep(rng.uniform(*TASK_SECONDS))
        statuses[name] = "failed" if rng.random() < FAIL_RATE else "completed"

    while True:
        run_state["run"] += 1
        run_state["phase"] = "running"
        statuses.clear()
        statuses.update({n.task.task_name: "pending" for n in dag_global.nodes})
        for level in sorted(by_level):
            ready = []
            for node in by_level[level]:
                deps_ok = all(
                    statuses[dep.task.task_name] == "completed"
                    for dep in node.dependencies
                )
                if deps_ok:
                    ready.append(node)
                else:
                    statuses[node.task.task_name] = "skipped"
            await asyncio.gather(*(run_task(node) for node in ready))
        failed = "failed" in statuses.values()
        run_state["phase"] = "failed" if failed else "completed"
        await asyncio.sleep(PAUSE_BETWEEN_RUNS)


def run_nicegui_app() -> None:
    """
    Serve the live DAG page on http://127.0.0.1:8080.

    This function requires NiceGUI to be installed:
    pip install "taskiq-flow[nicegui]"
    """
    try:
        from nicegui import app, background_tasks, ui  # noqa: PLC0415

        from taskiq_flow.integration.nicegui import LiveDAGPreview  # noqa: PLC0415
    except ImportError:
        logger.error('NiceGUI is not installed: pip install "taskiq-flow[nicegui]"')
        raise

    if dag_global is not None:
        app.on_startup(lambda: background_tasks.create(simulate_runs()))

    @ui.page("/")
    def dag_viewer_page() -> None:
        """Live view of the pipeline: diagram, progress, tasks, statistics."""
        ui.query("body").classes("bg-slate-50")
        title = "text-xs font-semibold uppercase tracking-wide text-slate-500"

        with ui.column().classes("w-full max-w-6xl mx-auto p-8 gap-6"):
            ui.label("TaskIQ Flow · simulated run").classes(title)
            ui.label("E-commerce Analytics Pipeline").classes(
                "text-3xl font-semibold text-slate-800 -mt-4",
            )
            if dag_global is None:
                ui.label("No DAG to display").classes("text-red-600")
                return

            levels = 1 + max(node.level for node in dag_global.nodes)
            ui.label(
                f"{len(dag_global.nodes)} tasks · "
                f"{len(dag_global.edges)} dependencies · {levels} levels",
            ).classes("text-slate-500 -mt-4")

            # Refreshes diagram + table from the simulated statuses
            preview = LiveDAGPreview(
                update_interval=0.5,
                status_source=lambda: dict(statuses),
            )
            preview.dag = dag_global

            with ui.card().classes("w-full p-6 gap-3"):
                with ui.row().classes("w-full items-center justify-between"):
                    ui.label("Dataflow").classes(title)
                    run_label = ui.label().classes("text-sm text-slate-600")
                progress = ui.linear_progress(value=0, show_value=False).props(
                    "rounded size=8px color=indigo-6 track-color=grey-3",
                )
                preview.render_mermaid()

            with ui.card().classes("w-full p-6"):
                ui.label("Tasks").classes(title)
                preview.render_table()

            with ui.row().classes("w-full gap-6 no-wrap"):
                with ui.card().classes("flex-1 p-6"):
                    ui.label("Critical path").classes(title)
                    preview.render_critical_path()
                with ui.card().classes("flex-1 p-6"):
                    ui.label("Parallel groups").classes(title)
                    preview.render_parallel_groups()

            def update_progress() -> None:
                total = len(dag_global.nodes)
                done = sum(
                    s in {"completed", "failed", "skipped"} for s in statuses.values()
                )
                progress.value = done / total if total else 0
                phase = {
                    "running": f"running · {done}/{total} tasks done",
                    "completed": "completed · next run in a few seconds",
                    "failed": "failed · next run in a few seconds",
                }.get(run_state["phase"], "starting")
                run_label.text = f"Run #{run_state['run']} · {phase}"

            preview.start(dag_global)
            ui.timer(0.5, update_progress)

    ui.run(title="TaskIQ Flow DAG Viewer", port=8080)


# NiceGUI re-runs this file as "__mp_main__" in its server process: both
# names must build the DAG and call ui.run().
if __name__ in {"__main__", "__mp_main__"}:
    # Build the DAG (no task is executed), then serve it on port 8080
    asyncio.run(main())
    run_nicegui_app()
