"""
analyzer.py  (stage 2 worker)

One MPI process. Inside it, T OMP4Py threads find skills in the postings
of one batch at the same time.
"""

import sys

import mpi4py
mpi4py.rc.thread_level = "funneled"   # only the main thread calls MPI
from mpi4py import MPI
from omp4py import *

from skills import find_skills

comm = MPI.COMM_WORLD
rank = comm.Get_rank()

T = int(sys.argv[1])    # threads in this process


# ---------------------------------------------------------------------------
# Threads inside this process
# ---------------------------------------------------------------------------
@omp
def analyze_batch(texts):
    n = len(texts)
    results = [None] * n        # each thread writes only its own results[i]
    with omp("parallel for"):   # OpenMP: one posting per thread
        for i in range(n):
            results[i] = find_skills(texts[i])
    return results


# ---------------------------------------------------------------------------
# MPI loop: wait for a batch from rank 0, find skills, send the counts back
# ---------------------------------------------------------------------------
omp_set_num_threads(T)

# tell rank 0 our role and thread count, then start together
comm.send({"rank": rank, "role": "analyzer", "threads": T}, dest=0)
comm.Barrier()

while True:
    task = comm.recv(source=0)
    if task["type"] == "stop":
        break

    # one skill list per posting, found by parallel threads
    results = analyze_batch(task["texts"])

    # number of postings in this batch that ask for each skill
    counts = {}
    for skills_found in results:
        for skill in skills_found:
            counts[skill] = counts.get(skill, 0) + 1

    comm.send({"type": "batch_done", "rank": rank,
               "number": len(task["texts"]), "counts": counts}, dest=0)
