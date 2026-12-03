# Job Tech Analyzer

A parallel and distributed job-skill analyzer built with **hybrid MPI + OpenMP** in Python. It collects real job postings for a job title (job title, country, count), finds the tech skills they ask for, ranks them, and measures how much faster the work runs as MPI processes and OpenMP threads are added.

Example: *"Power BI appears in 70% of Data Analyst postings in the Philippines."*

Final project for **Parallel and Distributed Computing (PND)**.

## Purpose

Job ads say what employers want, but reading hundreds of them by hand is slow. This system does it for you:

1. **Collects** real postings for a job title and country (stage 1, network-bound).
2. **Reads** each posting and finds which tech skills it asks for (stage 2, CPU-bound).
3. **Ranks** the skills by the share of postings that ask for them.
4. **Measures** how much faster each stage gets with more MPI processes and OpenMP threads (time, speedup, efficiency), so the project can show where parallelism helps.

## Features

- Real job postings from the JSearch API (Google for Jobs, which includes LinkedIn, JobStreet, Indeed and others)
- Two-stage pipeline: **fetchers** collect pages, **analyzers** find skills, both running at the same time
- Hybrid parallelism: MPI processes share work by messages, and OpenMP threads (OMP4Py) work inside each process
- Master-worker scheduling: rank 0 gives the next task to whichever worker is free
- About 125 tech skills, each counted once per posting
- Postings are added to a saved pool (`data/postings.json`) so stage 2 can be tested without the API
- Prints execution time, speedup and efficiency for each stage and overall

## How it works

```
mpiexec ── rank 0     coordinator.py   manager: hands out work, removes duplicates, adds up counts, times the run
        ├─ ranks 1..R1 fetcher.py      stage 1: fetch job pages (T1 threads each)
        └─ next R2     analyzer.py     stage 2: find skills in postings (T2 threads each)
                          └─ imports skills.py
```

All files run as **one MPI job** (MPMD). Workers never talk to each other directly; they only exchange messages with rank 0.

1. Rank 0 makes a fixed page list: pages 1 to N, N = count ÷ 10 rounded up (10 postings per page, at most 50 pages). Every page is handed out, so after duplicates are removed you may get fewer unique postings than asked. Pages are never added, and a page with no new postings does not stop the run. Only 3 failed pages in a row stop it.
2. Fetchers ask for work, fetch their pages in parallel threads, clean the text, and send postings back.
3. Rank 0 removes duplicates (same job id, or same title + company) and adds the new postings to `data/postings.json`.
4. Analyzers ask for batches of 5 × T postings (T = threads of that analyzer, so every thread gets 5), find the skills in parallel threads, and send counts back.
5. Rank 0 combines the counts, ranks the skills, and prints the results and the performance table.

## Requirements

- Linux (tested on Fedora, 16 cores) or Windows 10/11 (see the note under Setup)
- Open MPI or MPICH on Linux, [Microsoft MPI](https://learn.microsoft.com/en-us/message-passing-interface/microsoft-mpi) (MS-MPI) on Windows
- Python 3.13t (free-threaded, for real thread speedup)
- `mpi4py`, `omp4py`, `requests`
- A free [JSearch API key](https://www.openwebninja.com/api/jsearch) from OpenWeb Ninja

## Setup

Get the code first: `git clone <repo-url>` and `cd job-tech-analyzer` (or unzip the project folder).

### Linux (Fedora)

```bash
sudo dnf install openmpi openmpi-devel gcc
module load mpi/openmpi-x86_64

pip install --user uv
uv python install 3.13t
uv venv --python 3.13t .venv
source .venv/bin/activate
uv pip install -r requirements.txt
cp .env.example .env
```

### Windows (PowerShell or Command Prompt)

1. Install both MS-MPI files from the Microsoft MPI page: `msmpisetup.exe` (runtime, gives `mpiexec`) and `msmpisdk.msi` (needed to install `mpi4py`). Open a new terminal afterwards so `mpiexec` is on the PATH.
2. Then:

```powershell
pip install uv
uv python install 3.13t
uv venv --python 3.13t .venv
.venv\Scripts\activate
uv pip install -r requirements.txt
copy .env.example .env
```

In PowerShell, if `activate` is blocked, run `Set-ExecutionPolicy -Scope Process RemoteSigned` first.

### Check the free-threaded Python (GIL off)

Threads only run in parallel when the GIL is off. With the environment active:

```bash
python -c "import sys; print(sys.version); print('GIL enabled:', sys._is_gil_enabled())"
```

It must say `3.13...free-threading` and `GIL enabled: False`. If it says `True`, the environment was not made with `3.13t`: delete `.venv` and redo the Setup. Every run also prints the Python version and GIL state in its results. Do not set `PYTHON_GIL=1`. Also check MPI: `mpiexec --version`.

### Your API key (both systems)

1. Sign up at the [JSearch page](https://www.openwebninja.com/api/jsearch) and copy your API key from the dashboard.
2. Put it in `.env` (made by the `cp`/`copy` step above, never commit it):

```
JSEARCH_KEY=your_key_here
```

The fetchers read `.env` from the project folder. The environment variable `JSEARCH_KEY` is ignored. If no key is found, the program prints an error and exits before any API request.

Every command below runs from the project folder with the environment active (Linux: `source .venv/bin/activate`, Windows: `.venv\Scripts\activate`).

## How to run

Quick start: run the Stage 2 test below first. It needs no API key, but needs `data/postings.json`; if the file is missing, do a live Stage 1 run once to create it.

Every run prints one performance row. Rank 0 finds the mode from its arguments and the workers that joined.

```bash
# Stage 1 test (live, fetchers only): fetch, remove duplicates, add to the pool, no analysis
mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 : -n 2 python fetcher.py 2

# Stage 2 test (no API, analyzers only): analyzes the whole saved pool
mpiexec -n 1 python coordinator.py --stage2 : -n 4 python analyzer.py 1

# Overall (live, fetchers + analyzers): both stages run at the same time as a pipeline
mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 : -n 2 python fetcher.py 2 : -n 4 python analyzer.py 1
```

- `-n R python fetcher.py T` means R fetcher processes with T threads each; the same for analyzers.
- Live modes need a title, a 2-letter country and a count. They call the API (1 credit per page, about 200 a month on the free plan) and add their postings to `data/postings.json` (old ones stay, duplicates are skipped). Overall analyzes only the postings of this run.
- Pages are started 1.1 seconds apart (`REQUEST_GAP` in `coordinator.py`, a politeness delay for the free plan rate limit).
- Wrong arguments, a missing key, a missing or empty pool, or fetchers in a `--stage2` run print the error and the usage and exit; no API call is made.
- `--t1 <seconds>` (anywhere in the coordinator's arguments) is the 1x1 time of the same mode, so speedup and efficiency can be printed. Without it, a 1x1 run is the baseline (1.00, 100%) and other runs print `n/a`.
- A live display shows progress, workers and top skills. If your terminal cannot redraw in place, set `LIVE_IN_PLACE = False` at the top of `coordinator.py`: a new copy is printed every 2 seconds instead.
- Failed pages and the request time per page (min, avg, max; both not shown in `--stage2` runs), warnings and errors are listed in the results, not during the run. A warning appears when 1 + R x T of all workers is more than the CPU cores.
- Linux only: if `mpiexec` says there are not enough slots:

```bash
export OMPI_MCA_rmaps_base_oversubscribe=1 PRTE_MCA_rmaps_default_mapping_policy=:oversubscribe
```

## How to test

1. **Stage 1** (live, `"Data Analyst" ph 100`, once each): fetchers 1x1, 4x1, 2x2, 1x4, 4x4.
2. **Build the pool** (live, not timed): stage 1 at 1x1 for Software Engineer, Web Developer, Data Scientist, DevOps Engineer, 100 each.
3. **Stage 2** (`--stage2`, 3 runs each): analyzers 1x1, 4x1, 2x2, 1x4, 4x4.
4. **Overall** (live): 1x1 + 1x1 baseline first, then the best stage 1 split + best stage 2 split with the baseline time, e.g.

```bash
mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 --t1 15.8 : -n 2 python fetcher.py 2 : -n 4 python analyzer.py 1
```

## Performance metrics

- Speedup: `S = T1 / Tp`
- Efficiency: `E = S / p`, where `p = ranks x threads` (workers only, not rank 0)
- Overall efficiency: `S / ((p1 + p2) / 2)`, since the overall baseline already uses 2 workers
- Stage 1 test time: start until the last page result is received. Stage 2 test time: first batch sent until the last result is received. Overall: start to end.

## Project structure

```
coordinator.py   rank 0, the manager
fetcher.py       stage 1 workers (JSearch pages)
analyzer.py      stage 2 workers (skill matching)
skills.py        tech skill list and matching rules
data/postings.json   saved pool of postings (created by a live run)
```

## Limitations

- Runs on one computer to simulate a cluster, so message costs are lower than on a real network.
- Uses an API instead of web scraping, since LinkedIn and JobStreet do not allow scrapers.
- The free API plan allows about 200 requests a month, so stage 2 is tested on the saved pool.
- Skills are found by word matching, so a few false matches or misses are possible.