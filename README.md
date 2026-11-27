# Flock-em

SOSP '21 RDMA RPC library reproduction (RC rings, credits, TCQ coalescing, symbiotic scheduling).

## Build

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

## Configure hosts

Edit `repro/env.sh` (SSH aliases, RDMA devices, server IP), then:

```bash
source repro/env.sh
```

## Run

Small sanity check (2 clients):

```bash
bash repro/run_small.sh
```

Paper-scale figures (6–12):

```bash
bash repro/run_full.sh all          # or: fig6 | fig9 | fig10 | fig11 | fig12
python3 repro/plot_paper.py
```

Outputs go to `repro/results/` (CSVs) and `repro/results/figs/` (PNG/PDF). That directory is gitignored.

## Single-node smoke

```bash
./build/flock_echo_server --dev mlx5_2 --clients 1 --qps 16
./build/flock_echo_client --dev mlx5_2 --host 127.0.0.1 --iters 1000
```

