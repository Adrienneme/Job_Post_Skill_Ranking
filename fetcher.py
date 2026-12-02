"""
fetcher.py  (stage 1 worker)

One MPI process. Inside it, T OMP4Py threads fetch pages at the same time.
  live:   calls the JSearch API, saves each page and how long it took
  replay: reads the saved page and waits the same time (no API request)
"""

import sys
import os
import time
import json
import re
import html

import requests

import mpi4py
mpi4py.rc.thread_level = "funneled"   # only the main thread calls MPI
from mpi4py import MPI
from omp4py import *

comm = MPI.COMM_WORLD
rank = comm.Get_rank()

T = int(sys.argv[1])    # threads in this process

API_URL = "https://api.openwebninja.com/jsearch/search"
PAGES_DIR = os.path.join("data", "pages")

API_KEY = ""
with open(".env", "r", encoding="utf-8") as f:
    for line in f:
        if line.startswith("JSEARCH_KEY="):
            API_KEY = line[len("JSEARCH_KEY="):].strip()


# ---------------------------------------------------------------------------
# One page = one API request (live) or one saved file (replay)
# ---------------------------------------------------------------------------
def make_posting(job):
    """Keep only the fields we need from one JSearch job."""
    text = job.get("job_description") or ""
    for line in (job.get("job_highlights") or {}).get("Qualifications") or []:
        text += " " + line
    text = html.unescape(text)
    text = re.sub(r"<[^>]+>", " ", text)    # remove HTML tags
    text = re.sub(r"\s+", " ", text).strip()
    return {"title": job.get("job_title") or "",
            "company": job.get("employer_name") or "",
            "text": text}


def get_page(page, title, replay):
    """Return [postings, error message] for one page number."""
    path = os.path.join(PAGES_DIR, f"page_{page}.json")

    if replay:
        if not os.path.exists(path):
            return [[], ""]                 # no saved page = no more results
        with open(path, "r", encoding="utf-8") as f:
            saved = json.load(f)
        time.sleep(saved["seconds"])        # wait as long as the real request
        return [saved["jobs"], ""]

    start = time.time()     # time.time, not MPI.Wtime: no MPI calls in threads
    params = {"query": title + " jobs", "page": page}
    error = ""
    for attempt in range(2):            # try once, then retry once
        error = ""
        try:
            response = requests.get(API_URL, headers={"X-API-Key": API_KEY}, timeout=90,
                                    params=params)
            if response.status_code != 200:
                error = f"page {page}: HTTP {response.status_code}"
        except Exception as problem:
            error = f"page {page}: {problem}"
        if error == "":
            break
        if attempt == 0:
            time.sleep(2)               # wait before the retry
    if error != "":
        return [[], error + " (retried once)"]
    seconds = time.time() - start       # includes the retry and the wait
    data = response.json().get("data")
    if isinstance(data, dict):
        data = data.get("jobs")
    jobs = [make_posting(job) for job in data or []]

    os.makedirs(PAGES_DIR, exist_ok=True)   # save page + time for replay
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"page": page, "seconds": seconds, "jobs": jobs}, f)
    return [jobs, ""]    # [postings, error message]


# ---------------------------------------------------------------------------
# Threads inside this process
# ---------------------------------------------------------------------------
@omp
def fetch_pages(pages, title, replay):
    n = len(pages)
    results = [None] * n        # each thread writes only its own results[i]
    with omp("parallel for"):   # OpenMP: one page per thread
        for i in range(n):
            results[i] = get_page(pages[i], title, replay)
    return results


# ---------------------------------------------------------------------------
# MPI loop: wait for pages from rank 0, fetch them, send the postings back
# ---------------------------------------------------------------------------
omp_set_num_threads(T)

# tell rank 0 our role and thread count, then start together
comm.send({"rank": rank, "role": "fetcher", "threads": T}, dest=0)
comm.Barrier()

while True:
    task = comm.recv(source=0)
    if task["type"] == "stop":
        break

    # fetch all given pages at once, one thread per page
    results = fetch_pages(task["pages"], task["title"], task["replay"])

    # combine the pages: postings, error messages, and how many pages came back empty
    jobs = []
    errors = []
    empty_pages = 0
    for result in results:
        if len(result[0]) == 0 and result[1] == "":     # succeeded, but no jobs
            empty_pages += 1
        if result[1] != "":
            errors.append(result[1])
        jobs += result[0]

    comm.send({"type": "pages_done", "rank": rank, "pages": task["pages"],
               "jobs": jobs, "errors": errors, "empty_pages": empty_pages}, dest=0)
