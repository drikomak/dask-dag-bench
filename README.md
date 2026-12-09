# Synthetic Dask DAG Generator & Scheduler Benchmark

Projet du module **Advanced Programming and Parallel Computing** (Section 14.2.5 — *Distributed: Dask and Ray*).

## Objectif

Construire un générateur de DAGs synthétiques paramétrables (topologies, nature et taille des tâches, transferts mémoire) afin d'évaluer expérimentalement le comportement des **stratégies de task fusion** et des **schedulers Dask** (`synchronous`, `threads`, `processes`, `dask.distributed`), puis formuler des recommandations de tuning.

## Structure du projet

```text
.
├── app.py                     # Interface graphique interactive (Streamlit)
├── synthetic_dask_dag.py      # Starter script d'origine (référence)
├── pyproject.toml             # Configuration du package Python
├── requirements.txt           # Dépendances figées pour la reproductibilité
├── src/dask_dag_bench/
│   ├── workloads.py           # Tâches calibrables (sleep, CPU Python, CPU NumPy, payloads)
│   ├── dag_generator.py       # Générateur de DAGs (chain, wide, tree, layered, random)
│   ├── fusion.py              # Contrôle et analyse de la task fusion
│   ├── schedulers.py          # Wrappers schedulers (sync, threads, processes, distributed)
│   ├── benchmark.py           # Harnais de benchmark reproductible
│   ├── plots.py               # Génération des graphiques et visuels
│   └── cli.py                 # Interface ligne de commande
├── tests/                     # Tests unitaires (pytest)
└── results/
    ├── data/                  # Fichiers CSV/JSON générés par les benchmarks
    └── figures/               # Graphiques PNG générés pour le rapport
```

## Installation

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install --no-deps -e .
```

*(Optionnel pour l'export d'images Graphviz avec `dask.visualize` : installer le binaire système `graphviz`, ex. `brew install graphviz` sur macOS. L'interface Streamlit affiche déjà les DAGs via Matplotlib sans cette dépendance.)*

## Interface graphique (Streamlit)

Pour piloter le générateur de DAGs et lancer les benchmarks depuis ton navigateur (sans taper de commandes) :

```bash
.venv/bin/streamlit run app.py
```

*(Ou directement `streamlit run app.py` si ton environnement virtuel `.venv` est déjà activé via `source .venv/bin/activate`.)*

L'application s'ouvre automatiquement sur `http://localhost:8501` et permet de :
- régler les paramètres du DAG (nombre de tâches, dépendances max, seed, durées) via des sliders ;
- visualiser le graphe des tâches (entrées en vert, tâches intermédiaires en bleu, sorties finales en rouge) et ses statistiques (profondeur, largeur, travail cumulé) ;
- lancer et comparer plusieurs schedulers Dask (`synchronous`, `threads`, `processes`) avec tableau de temps, calcul du **speedup** et graphique comparatif ;
- vérifier automatiquement que tous les schedulers retournent les mêmes résultats.

Cette interface sera enrichie au fil des étapes (workloads réels, 5 topologies, task fusion, `dask.distributed` et export CSV/PNG).

## Utilisation en ligne de commande & tests

```bash
# Lancer les tests unitaires
.venv/bin/pytest

# Tester le starter script original
.venv/bin/python synthetic_dask_dag.py --n 20 --max-deps 2 --seed 42 --run --scheduler threads
```
