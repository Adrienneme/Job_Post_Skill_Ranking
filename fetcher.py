"""
fetcher.py  (stage 1 worker)

One MPI process. Inside it, T OMP4Py threads fetch pages at the same time,
thread i fetches the i-th page of the message. Each page is one JSearch request.

Map of this file:
  1. Setup            threads, API URL
  2. API key          read_api_key()
  3. One page         make_posting(), get_page()
  4. Threads          fetch_pages()   (OpenMP)
  5. MPI loop         ask rank 0 for pages, fetch, send back
"""

import sys
import os
import re
import html
import time

import requests

import mpi4py
mpi4py.rc.thread_level = "funneled"   # only the main thread of each rank calls MPI
from mpi4py import MPI
from omp4py import *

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

API_URL = "https://api.openwebninja.com/jsearch/search"


# ---------------------------------------------------------------------------
# 2. API key
# ---------------------------------------------------------------------------
def read_api_key():
    """Get the key from the .env file next to this file. The shell variable is ignored on purpose."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.exists(path):
        return ""
    with open(path, "r", encoding="utf-8") as env_file:
        for line in env_file:
            line = line.strip()
            if line == "" or line.startswith("#") or "=" not in line:
                continue
            name, value = line.split("=", 1)       # split on the first "="
            if name.strip() == "JSEARCH_KEY":
                return value.strip().strip("\"'").strip()
    return ""


API_KEY = read_api_key()    # read once at startup, never printed


# ---------------------------------------------------------------------------
# 3. One page = one API request
# ---------------------------------------------------------------------------
def make_posting(job):
    """Keep only the raw fields we need from one JSearch job."""
    text = html.unescape(job.get("job_description") or "")
    text = re.sub(r"<[^>]+>", " ", text)    # remove HTML tags
    text = re.sub(r"\s+", " ", text).strip()
    return {"job_id": job.get("job_id") or "",
            "title": job.get("job_title") or "",
            "company": job.get("employer_name") or "",
            "text": text}


def get_page(page, title, country, start_time):
    """Return [postings, error, seconds] for one page. error is "" when the page worked."""
    # politeness delay: wait until our start time, like a real web crawler
    wait = start_time - time.time()
    if wait > 0:
        time.sleep(wait)
    t_start = time.time()       # request time starts here, after the politeness wait

    params = {"query": title, "page": page, "num_pages": 1, "country": country,
              "fields": "job_id,job_title,employer_name,job_description"}
    try:
        response = requests.get(API_URL, headers={"x-api-key": API_KEY},
                                params=params, timeout=90)     # no retry
    except Exception as problem:
        return [[], " ".join(str(problem).split())[:200], time.time() - t_start]
    if response.status_code != 200:
        body = " ".join(response.text.split())[:200]            # the body says why
        return [[], f"HTTP {response.status_code} {body}", time.time() - t_start]

    data = response.json().get("data")
    if isinstance(data, dict):
        data = data.get("jobs")
    return [[make_posting(job) for job in data or []], "", time.time() - t_start]


# ---------------------------------------------------------------------------
# 4. Threads inside this process
# ---------------------------------------------------------------------------
@omp
def fetch_pages(pages, starts, title, country):
    n = len(pages)
    results = [None] * n        # each thread writes only its own results[i]
    with omp("parallel"):       # OpenMP: thread i takes page i
        i = omp_get_thread_num()
        if i < n:
            got = get_page(pages[i], title, country, starts[i])
            results[i] = {"page": pages[i], "thread": i, "jobs": got[0], "error": got[1], "seconds": got[2]}
    return results


# ---------------------------------------------------------------------------
# 5. MPI loop: wait for pages from rank 0, fetch them, send the postings back
# ---------------------------------------------------------------------------
omp_set_num_threads(T)

# tell rank 0 our role and thread count, then start together
comm.send({"rank": rank, "role": "fetcher", "threads": T,
           "has_key": API_KEY != "", "python": PYTHON, "gil_on": GIL_ON}, dest=0)
comm.Barrier()

while True:
    task = comm.recv(source=0)
    if task["type"] == "stop":
        break

    # fetch all given pages at once, one thread per page
    results = fetch_pages(task["pages"], task["starts"], task["title"], task["country"])

    comm.send({"type": "pages_done", "rank": rank, "results": results}, dest=0)
