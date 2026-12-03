"""
analyzer.py  (stage 2 worker)

One MPI process. Inside it, T OMP4Py threads find skills in the postings
of one batch at the same time.

Map of this file:
  1. Setup
  2. Threads          analyze_batch()   (OpenMP)
  3. MPI loop         ask rank 0 for a batch, find skills, send counts back
"""

import sys

import mpi4py
mpi4py.rc.thread_level = "funneled"   # only the main thread of each rank calls MPI
from mpi4py import MPI
from omp4py import *

from skills import find_skills

# Python version and GIL state, read after all imports (an import can turn the GIL back on).
# sys._is_gil_enabled() exists from Python 3.13; older Pythons always have the GIL.
GIL_ON = sys._is_gil_enabled() if hasattr(sys, "_is_gil_enabled") else True
PYTHON = ".".join(str(n) for n in sys.version_info[:3])

# ---------------------------------------------------------------------------
# 1. Setup
# ---------------------------------------------------------------------------
comm = MPI.COMM_WORLD
rank = comm.Get_rank()

T = int(sys.argv[1])    # threads in this process


# ---------------------------------------------------------------------------
# 2. Threads inside this process
# ---------------------------------------------------------------------------
@omp
def analyze_batch(texts):
    n = len(texts)
    results = [None] * n        # each thread writes only its own slots
    handled = [0] * T           # handled[i] = postings done by thread i
    with omp("parallel"):       # OpenMP: thread i takes postings i, i+T, i+2T, ...
        i = omp_get_thread_num()
        for k in range(i, n, T):
            results[k] = find_skills(texts[k])
            handled[i] += 1
    return [results, handled]


# ---------------------------------------------------------------------------
# 3. MPI loop: wait for a batch from rank 0, find skills, send the counts back
# ---------------------------------------------------------------------------
omp_set_num_threads(T)

# tell rank 0 our role and thread count, then start together
comm.send({"rank": rank, "role": "analyzer", "threads": T,
           "python": PYTHON, "gil_on": GIL_ON}, dest=0)
comm.Barrier()

while True:
    task = comm.recv(source=0)
    if task["type"] == "stop":
        break

    # one skill list per posting, found by parallel threads
    results, handled = analyze_batch(task["texts"])

    # number of postings in this batch that ask for each skill
    counts = {}
    for skills_found in results:
        for skill in skills_found:
            counts[skill] = counts.get(skill, 0) + 1

    comm.send({"type": "batch_done", "rank": rank, "number": len(task["texts"]),
               "counts": counts, "per_thread": handled}, dest=0)
