# Job Tech Analyzer

A parallel and distributed job-skill analyzer built with **hybrid MPI + OpenMP** in Python. It collects real job postings for a job title (the place goes in the title), finds the tech skills they ask for, ranks them, and measures how much faster the work runs as MPI processes and OpenMP threads are added.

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

- Linux (tested on Fedora, 16 cores) or Windows 10/11 (see the note under Setup)
- Open MPI or MPICH on Linux, [Microsoft MPI](https://learn.microsoft.com/en-us/message-passing-interface/microsoft-mpi) (MS-MPI) on Windows
- Python 3.13t (free-threaded, for real thread speedup)
- `mpi4py`, `omp4py`, `requests`
- A free [JSearch API key](https://www.openwebninja.com/api/jsearch) from OpenWeb Ninja

## Setup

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

### Your API key (both systems)

Edit `.env` in the project folder and put your JSearch key in it:

```
JSEARCH_KEY=your_key_here
```

Every command below runs from the project folder with the environment active (Linux: `source .venv/bin/activate`, Windows: `.venv\Scripts\activate`).

## How to run

```bash
mpiexec -n 1 python coordinator.py "Data Analyst in manila" 100 : -n 2 python fetcher.py 2 : -n 2 python analyzer.py 2
```

Read it as three groups joined by `:`

| Part | Meaning |
| --- | --- |
| `coordinator.py "Data Analyst in manila" 100` | 1 process (rank 0). Job title (with the place), number of postings wanted |
| `-n 2 python fetcher.py 2` | 2 fetcher processes with 2 threads each (stage 1) |
| `-n 2 python analyzer.py 2` | 2 analyzer processes with 2 threads each (stage 2) |

- Only two arguments: the query and the number of postings. Put the place in the query, e.g. `"Software Engineer in the philippines" 50`.
- Only postings whose title contains the role words are kept (the part before `" in "`).
- This is a **live run**. It calls the API, deletes the old saved pages, then saves the new pages in `data/pages/` and the postings in `data/postings.json`.
- The free API plan allows about 200 requests a month (1 request = 1 page of 10 postings), so do one live run and use replay for everything else.
- The command is the same on Linux and Windows. Keep the quotes around the title.
- Linux only: if `mpiexec` says there are not enough slots, allow more processes than cores:

```bash
export OMPI_MCA_rmaps_base_oversubscribe=1 PRTE_MCA_rmaps_default_mapping_policy=:oversubscribe
```

MS-MPI on Windows does not need this.

At the end you get the skill ranking, the number of postings analyzed and skipped, and a timing table.

## How to test

The test commands are the same on Linux and Windows. Testing means timing each stage with different numbers of processes (R) and threads (T) on the **same saved data**, then comparing against the 1×1 baseline. Do the live run above first so `data/` exists.

### 1. Test stage 1 (fetchers only, on saved pages)

```bash
# baseline 1 x 1: note its time, call it T1
mpiexec -n 1 python coordinator.py "Data Analyst in manila" 100 --replay : -n 1 python fetcher.py 1

# other settings: pass the baseline time with --t1
mpiexec -n 1 python coordinator.py "Data Analyst in manila" 100 --replay --t1 T1 : -n 2 python fetcher.py 2
```

### 2. Test stage 2 (analyzers only, on saved postings)

```bash
mpiexec -n 1 python coordinator.py --stage2 data/postings.json : -n 1 python analyzer.py 1
mpiexec -n 1 python coordinator.py --stage2 data/postings.json --t1 T1 : -n 2 python analyzer.py 2
```

### 3. Test the full pipeline (both stages, on saved pages)

```bash
# baseline 1 x 1 + 1 x 1: note the Stage 1, Stage 2 and Overall times
mpiexec -n 1 python coordinator.py "Data Analyst in manila" 100 --replay : -n 1 python fetcher.py 1 : -n 1 python analyzer.py 1

# other settings: pass the three baseline times
mpiexec -n 1 python coordinator.py "Data Analyst in manila" 100 --replay --t1 S1 S2 OVERALL : -n 2 python fetcher.py 2 : -n 2 python analyzer.py 2
```

Repeat each test with 1×1, 4×1, 2×2 and 1×4 (R × T) to find the best split of processes and threads.

| Option | Description |
| --- | --- |
| `--replay` | Use saved pages and their saved delays instead of calling the API |
| `--stage2 FILE` | Test stage 2 only, on saved postings |
| `--t1 A` | 1×1 baseline time of the stage, for speedup and efficiency (stage tests) |
| `--t1 S1 S2 OVERALL` | 1×1 baseline times of stage 1, stage 2 and overall (full pipeline) |

### Reading the result

The table at the end shows time, speedup and efficiency per stage (example layout, numbers are illustrative):

```
Stage      R x T        Time (s)    Speedup   Efficiency
Stage 1    2 x 2         152.614       2.10         52%
```

- Without `--t1`, a 1×1 run prints speedup 1.00 and efficiency 100%. Other runs without it print `n/a`.
- Replay waits as long as the real request took, so stage 1 times are realistic but slow (minutes for 100 postings). Stage 2 is fast.
- `Postings analyzed: N (asked for M)` can be above M: pages already fetched are always kept in full.

## Live display

While a run is going, rank 0 draws a full-screen view (like `htop`): title and elapsed time, R × T of each stage, progress bars for stage 1 (pages) and stage 2 (postings), one line per worker (what it is doing and how many it finished), and the top 10 skills so far. It is shown for 2 seconds at the end, then the final ranking and performance table are printed. Failed API requests are listed under the table.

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