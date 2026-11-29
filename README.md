# Job Tech Analyzer

A parallel and distributed job-skill analyzer built with **hybrid MPI + OpenMP** in Python. It collects real job postings for a job title and country, finds the tech skills they ask for, ranks them, and measures how much faster the work runs as MPI processes and OpenMP threads are added.

Example: *"Power BI appears in 70% of Data Analyst postings in the Philippines."*

Final project for **Parallel and Distributed Computing (PND)**.

## Features

- Real job postings from the JSearch API (Google for Jobs, which includes LinkedIn, JobStreet, Indeed and others)
- Two-stage pipeline: **fetchers** collect pages, **analyzers** find skills, both running at the same time
- Hybrid parallelism: MPI processes share work by messages, and OpenMP threads (OMP4Py) work inside each process
- Master-worker scheduling: rank 0 gives the next task to whichever worker is free
- About 125 tech skills, each counted once per posting
- Live full-screen terminal display with progress bars, worker status and top skills
- Replay mode: reruns saved pages with their real network delays, for fair and free benchmarks
- Prints execution time, speedup and efficiency for each stage and overall

## How it works

```
mpiexec ── rank 0     coordinator.py   manager: hands out work, removes duplicates, adds up counts, times the run
        ├─ ranks 1..R1 fetcher.py      stage 1: fetch job pages (T1 threads each)
        └─ next R2     analyzer.py     stage 2: find skills in postings (T2 threads each)
                          └─ imports skills.py
```

All files run as **one MPI job** (MPMD). Workers never talk to each other directly; they only exchange messages with rank 0.

1. Rank 0 works out the pages needed (10 postings per page).
2. Fetchers ask for work, fetch their pages in parallel threads, clean the text, and send postings back.
3. Rank 0 removes duplicates (same title + company).
4. Analyzers ask for batches of 5 postings, find the skills in parallel threads, and send counts back.
5. Rank 0 combines the counts, ranks the skills, and prints the results and the performance table.

## Requirements

- Linux (tested on Fedora, 16 cores)
- Open MPI (or MPICH)
- Python 3.13t (free-threaded, for real thread speedup)
- `mpi4py`, `omp4py`, `requests`
- A free [JSearch API key](https://www.openwebninja.com/api/jsearch) from OpenWeb Ninja

## Setup

```bash
sudo dnf install openmpi openmpi-devel gcc
module load mpi/openmpi-x86_64

pip install --user uv
uv python install 3.13t
uv venv --python 3.13t .venv
source .venv/bin/activate
uv pip install omp4py mpi4py requests
```

Create a `.env` file in the project folder with your key:

```
JSEARCH_KEY=your_key_here
```

## Usage

Run from the project folder with the environment active. The numbers after `-n` are processes; the number after each worker file is its threads.

```bash
# Collect real postings (live data)
mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 : -n 2 python fetcher.py 2 : -n 4 python analyzer.py 1

# Stage 1 test on saved pages
mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 --replay : -n 4 python fetcher.py 1

# Stage 2 test on saved postings
mpiexec -n 1 python coordinator.py --stage2 data/postings.json : -n 4 python analyzer.py 1
```

| Option | Description |
| --- | --- |
| `--replay` | Use saved pages instead of calling the API |
| `--stage2 FILE` | Test stage 2 only, on saved postings |
| `--t1 A` / `--t1 A B C` | 1×1 baseline time(s), to print speedup and efficiency |
| `--batch N` | Postings per batch (default 5) |
| `--quiet` | Turn off the live display |

## Performance metrics

- Speedup: `S = T1 / Tp`
- Efficiency: `E = S / p`, where `p = ranks × threads`
- Overall efficiency: `S / ((p1 + p2) / 2)`, since the overall baseline already uses 2 workers

Each stage is tested with 1×1, 4×1, 2×2 and 1×4 on the same saved data to find the best split of processes and threads.

## Project structure

```
coordinator.py   rank 0, the manager
fetcher.py       stage 1 workers (JSearch pages, live or replay)
analyzer.py      stage 2 workers (skill matching)
skills.py        tech skill list and matching rules
.env             API key (not committed)
data/            saved pages and postings (created by a live run)
```

## Limitations

- Runs on one computer to simulate a cluster, so message costs are lower than on a real network.
- Uses an API instead of web scraping, since LinkedIn and JobStreet do not allow scrapers.
- The free API plan allows about 200 requests a month, so benchmarks use replay mode.
- Skills are found by word matching, so a few false matches or misses are possible.