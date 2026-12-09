"""Interactive Streamlit interface for Dask DAG Bench.

Launch with:
    .venv/bin/streamlit run app.py
"""
from __future__ import annotations

import os
import random
import time
from typing import Any

import dask
from dask import compute, delayed
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch
import pandas as pd
import streamlit as st

from dask_dag_bench import __version__


# ---------------------------------------------------------------------------
# Starter-compatible DAG builder (top-level tasks so `processes` pickles cleanly)
# ---------------------------------------------------------------------------
def _starter_work(idx: int, sleep_for: float, *_: Any) -> int:
    s = 0
    for j in range(10):
        s += (idx + j) % 7
    time.sleep(sleep_for)
    return idx + s


def build_starter_dag(
    n: int,
    max_deps: int,
    seed: int,
    min_time: float,
    max_time: float,
) -> tuple[dict[int, Any], list[Any], list[tuple[int, int]], dict[int, float]]:
    """Build a random acyclic Dask DAG and return (tasks, roots, edges, durations)."""
    rand = random.Random(seed)
    tasks: dict[int, Any] = {}
    dependents_count: dict[int, int] = {i: 0 for i in range(n)}
    edges: list[tuple[int, int]] = []
    durations: dict[int, float] = {}

    for i in range(n):
        possible = list(range(0, i))
        k = rand.randint(0, min(len(possible), max_deps))
        deps = rand.sample(possible, k=k) if k > 0 else []
        sleep_for = rand.uniform(min_time, max_time)
        durations[i] = sleep_for

        dep_objs = [tasks[d] for d in deps]
        if deps:
            tasks[i] = delayed(_starter_work)(i, sleep_for, *dep_objs)
            for d in deps:
                dependents_count[d] += 1
                edges.append((d, i))
        else:
            tasks[i] = delayed(_starter_work)(i, sleep_for)

    roots = [tasks[i] for i, c in dependents_count.items() if c == 0]
    return tasks, roots, edges, durations


def compute_dag_levels(n: int, edges: list[tuple[int, int]]) -> dict[int, int]:
    """Assign each node to its topological depth (longest path from a source)."""
    parents: dict[int, list[int]] = {i: [] for i in range(n)}
    for u, v in edges:
        parents[v].append(u)

    levels: dict[int, int] = {}
    for i in range(n):
        if not parents[i]:
            levels[i] = 0
        else:
            levels[i] = 1 + max(levels[p] for p in parents[i])
    return levels


def draw_dag_matplotlib(n: int, edges: list[tuple[int, int]], levels: dict[int, int]) -> plt.Figure:
    """Render the DAG with Matplotlib (no system Graphviz `dot` binary needed)."""
    by_level: dict[int, list[int]] = {}
    for node, lvl in levels.items():
        by_level.setdefault(lvl, []).append(node)

    has_outgoing = {u for u, _ in edges}
    has_incoming = {v for _, v in edges}

    positions: dict[int, tuple[float, float]] = {}
    max_level = max(by_level) if by_level else 0
    max_width = max((len(nodes) for nodes in by_level.values()), default=1)

    for lvl, nodes in by_level.items():
        count = len(nodes)
        for idx, node in enumerate(nodes):
            x = (idx - (count - 1) / 2.0) * 1.4
            y = -lvl * 1.4
            positions[node] = (x, y)

    fig_w = min(max(6.5, max_width * 1.15), 14.0)
    fig_h = min(max(4.0, (max_level + 1) * 1.15), 10.0)
    fig, ax = plt.subplots(figsize=(fig_w, fig_h))

    for u, v in edges:
        x1, y1 = positions[u]
        x2, y2 = positions[v]
        arrow = FancyArrowPatch(
            (x1, y1),
            (x2, y2),
            arrowstyle="-|>",
            mutation_scale=11,
            color="#64748b",
            alpha=0.65,
            linewidth=1.1,
            shrinkA=14,
            shrinkB=14,
        )
        ax.add_patch(arrow)

    for node, (x, y) in positions.items():
        if node not in has_outgoing:
            color = "#ef4444"  # final output (root)
        elif node not in has_incoming:
            color = "#22c55e"  # entry task (leaf)
        else:
            color = "#3b82f6"  # intermediate task
        ax.scatter([x], [y], s=420, color=color, edgecolors="#0f172a", linewidths=1.2, zorder=3)
        ax.text(x, y, str(node), ha="center", va="center", color="white", fontsize=8.5, fontweight="bold", zorder=4)

    ax.set_title("DAG synthétique (Vert = entrée, Bleu = intermédiaire, Rouge = sortie finale)", fontsize=10)
    ax.axis("off")
    ax.margins(0.15)
    fig.tight_layout()
    return fig


def run_scheduler(roots: list[Any], scheduler: str) -> tuple[float, tuple[Any, ...]]:
    """Execute the DAG with a given Dask scheduler and return (elapsed_seconds, results)."""
    t0 = time.perf_counter()
    if scheduler == "synchronous":
        with dask.config.set(scheduler="synchronous"):
            res = compute(*roots)
    else:
        res = compute(*roots, scheduler=scheduler)
    elapsed = time.perf_counter() - t0
    return elapsed, res


# ---------------------------------------------------------------------------
# Streamlit UI
# ---------------------------------------------------------------------------
def main() -> None:
    st.set_page_config(page_title="Dask DAG Bench", page_icon="🔀", layout="wide")

    st.title("🔀 Dask DAG Bench — Interface interactive")
    st.caption(
        f"v{__version__} • Machine détectée : {os.cpu_count()} cœurs CPU • "
        f"Dask {dask.__version__}"
    )

    with st.sidebar:
        st.header("Paramètres du DAG")
        n_tasks = st.slider("Nombre de tâches (n)", min_value=5, max_value=80, value=20, step=1)
        max_deps = st.slider("Dépendances max par tâche", min_value=0, max_value=6, value=2, step=1)
        seed = int(st.number_input("Seed (reproductibilité)", min_value=0, max_value=999999, value=42, step=1))

        st.divider()
        st.header("Durée simulée (Starter)")
        min_ms, max_ms = st.slider(
            "Durée par tâche (ms)",
            min_value=5,
            max_value=200,
            value=(15, 60),
            step=5,
        )

        st.divider()
        st.header("Schedulers à comparer")
        schedulers = st.multiselect(
            "Sélectionne un ou plusieurs schedulers",
            options=["synchronous", "threads", "processes"],
            default=["synchronous", "threads"],
        )

        run_clicked = st.button("🚀 Lancer le benchmark", type="primary", use_container_width=True)

    tasks, roots, edges, durations = build_starter_dag(
        n=n_tasks,
        max_deps=max_deps,
        seed=seed,
        min_time=min_ms / 1000.0,
        max_time=max_ms / 1000.0,
    )
    levels = compute_dag_levels(n_tasks, edges)
    max_depth = (max(levels.values()) + 1) if levels else 0
    level_counts: dict[int, int] = {}
    for lvl in levels.values():
        level_counts[lvl] = level_counts.get(lvl, 0) + 1
    max_width = max(level_counts.values(), default=0)
    total_work_s = sum(durations.values())

    tab_explore, tab_roadmap = st.tabs(
        ["📊 Explorateur DAG & Schedulers", "🧭 Prochaines étapes (2 → 6)"]
    )

    with tab_explore:
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Tâches", len(tasks))
        c2.metric("Dépendances (arêtes)", len(edges))
        c3.metric("Sorties finales (roots)", len(roots))
        c4.metric("Profondeur / Largeur max", f"{max_depth} / {max_width}")
        c5.metric("Travail cumulé théorique", f"{total_work_s:.2f} s")

        col_graph, col_bench = st.columns([1.25, 1.0], gap="large")

        with col_graph:
            st.subheader("Visualisation du DAG")
            if n_tasks <= 60:
                fig = draw_dag_matplotlib(n_tasks, edges, levels)
                st.pyplot(fig)
                plt.close(fig)
            else:
                st.info("Affichage du graphe masqué au-delà de 60 tâches pour rester lisible.")

        with col_bench:
            st.subheader("Comparaison des schedulers")
            if run_clicked:
                if not schedulers:
                    st.warning("Sélectionne au moins un scheduler dans la barre latérale.")
                else:
                    rows = []
                    reference_outputs = None
                    all_match = True
                    progress = st.progress(0.0, text="Exécution en cours...")

                    for idx, sched in enumerate(schedulers):
                        progress.progress(idx / len(schedulers), text=f"Exécution avec `{sched}`...")
                        elapsed, res = run_scheduler(roots, sched)
                        if reference_outputs is None:
                            reference_outputs = res
                        elif res != reference_outputs:
                            all_match = False
                        rows.append({"Scheduler": sched, "Temps (s)": elapsed})

                    progress.progress(1.0, text="Terminé !")
                    df = pd.DataFrame(rows)

                    sync_rows = df.loc[df["Scheduler"] == "synchronous", "Temps (s)"]
                    baseline = float(sync_rows.iloc[0]) if not sync_rows.empty else total_work_s
                    df["Speedup"] = baseline / df["Temps (s)"]
                    df["Temps (s)"] = df["Temps (s)"].round(4)
                    df["Speedup"] = df["Speedup"].round(2)

                    st.dataframe(df, use_container_width=True, hide_index=True)

                    if all_match:
                        st.success("Cohérence vérifiée : tous les schedulers ont renvoyé exactement les mêmes résultats.")
                    else:
                        st.error("Incohérence détectée entre les sorties des schedulers !")

                    fig_bar, ax_bar = plt.subplots(figsize=(5.5, 3.4))
                    colors = ["#64748b", "#3b82f6", "#10b981"][: len(df)]
                    bars = ax_bar.bar(df["Scheduler"], df["Temps (s)"], color=colors)
                    ax_bar.set_ylabel("Temps d'exécution (s)")
                    ax_bar.set_title("Temps d'exécution par scheduler (plus bas = mieux)")
                    for bar, val in zip(bars, df["Temps (s)"]):
                        ax_bar.text(
                            bar.get_x() + bar.get_width() / 2,
                            val,
                            f"{val:.3f}s",
                            ha="center",
                            va="bottom",
                            fontsize=9,
                        )
                    fig_bar.tight_layout()
                    st.pyplot(fig_bar)
                    plt.close(fig_bar)
            else:
                st.info("Règle les paramètres à gauche puis clique sur **🚀 Lancer le benchmark**.")

    with tab_roadmap:
        st.markdown(
            """
            Cette interface va s'enrichir automatiquement à chaque étape :
            - **Étape 2 — Workloads réels** : `cpu_python` (GIL), `cpu_numpy`, `memory_payload` (Mo), *stragglers*.
            - **Étape 3 — 5 topologies** : `chain`, `wide`, `tree`, `layered` (shuffle), `random`.
            - **Étape 4 — Task Fusion & `dask.distributed`** : fusion ON/OFF (`ave-width`, `max-height`), `LocalCluster` (`n_workers × threads_per_worker`, `work-stealing`).
            - **Étape 5 — Harnais de benchmark** : répétitions multiples, CSV, pic RAM, overhead par tâche.
            - **Étape 6 — Export rapport** : téléchargement des figures PNG et grille de recommandations.
            """
        )


if __name__ == "__main__":
    main()
