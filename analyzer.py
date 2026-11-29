"""
analyzer.py  (stage 2 worker)

Finds the tech skills in each posting and sends the counts to rank 0.
Each analyzer is one MPI process. Inside it, T OpenMP threads (OMP4Py)
check several postings at the same time.

Started by mpiexec together with coordinator.py, for example:
    mpiexec -n 1 python coordinator.py --stage2 data/postings.json : -n 4 python analyzer.py 2

The last number is T, the number of threads in each analyzer.

Rank 0 sends a batch: a small list of posting texts (5 by default).
"""

import sys

import mpi4py
mpi4py.rc.thread_level = "funneled"   # only the main thread calls MPI
from mpi4py import MPI
from omp4py import *

from skills import find_skills

comm = MPI.COMM_WORLD
rank = comm.Get_rank()
size = comm.Get_size()

# Number of threads, from the command line (default 1)
T = 1
if len(sys.argv) > 1:
    T = int(sys.argv[1])


@omp
def analyze_batch(texts):
    """Find the skills in each text, one posting per thread at a time."""
    n = len(texts)
    results = [None] * n        # shared list, each thread writes its own spot
    with omp("parallel for"):
        for i in range(n):
            results[i] = find_skills(texts[i])
    return results


# ---------------------------------------------------------------------------
# Main program
# ---------------------------------------------------------------------------
omp_set_num_threads(T)

# Tell rank 0 who we are, then start together with everyone
comm.send({"type": "hello", "rank": rank, "role": "analyzer", "threads": T}, dest=0)
comm.Barrier()

while True:
    task = comm.recv(source=0)
    if task["type"] == "stop":
        break

    results = analyze_batch(task["texts"])

    # Count the skills of the whole batch (outside the omp block).
    # Each posting's list has every skill at most once,
    # so this counts "number of postings that ask for the skill".
    counts = {}
    for skills_found in results:
        for skill in skills_found:
            counts[skill] = counts.get(skill, 0) + 1

    comm.send({"type": "batch_done", "rank": rank,
               "number": len(task["texts"]), "counts": counts}, dest=0)
