"""
fetcher.py  (stage 1 worker)

Gets job result pages and cleans the text, then sends the postings to rank 0.
Each fetcher is one MPI process. Inside it, T OpenMP threads (OMP4Py) fetch
several pages at the same time.

Started by mpiexec together with coordinator.py, for example:
    mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 : -n 2 python fetcher.py 2

The last number is T, the number of threads in each fetcher.

Two modes (rank 0 tells the fetcher which one in every task message):
- live:   calls the JSearch API and saves each page, with how long it took,
          to data/pages/page_<number>.json
- replay: reads the saved page and waits the same time it took, instead of
          calling the API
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
size = comm.Get_size()

# Number of threads, from the command line (default 1)
T = 1
if len(sys.argv) > 1:
    T = int(sys.argv[1])

# The /search endpoint accepts real page numbers (search-v2 ignores "page"
# and needs a cursor instead, so pages could not be shared between fetchers).
API_URL = "https://api.openwebninja.com/jsearch/search"
def read_key():
    """Get the API key: first from the .env file, then from the environment."""
    if os.path.exists(".env"):
        with open(".env", "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line.startswith("JSEARCH_KEY="):
                    key = line[len("JSEARCH_KEY="):].strip()
                    if key != "":
                        return key
    return os.environ.get("JSEARCH_KEY", "")


API_KEY = read_key()
PAGES_DIR = os.path.join("data", "pages")
TIMEOUT = 90   # seconds to wait for JSearch before giving up


def clean_text(text):
    """Remove HTML tags and extra spaces from a description."""
    text = html.unescape(text)              # "&amp;" -> "&"
    text = re.sub(r"<[^>]+>", " ", text)    # remove <tags>
    text = re.sub(r"\s+", " ", text)        # many spaces -> one space
    return text.strip()


def make_posting(job):
    """Keep only the fields we need from one JSearch job."""
    text = job.get("job_description") or ""

    # Add the "Qualifications" list, if the API gives one
    highlights = job.get("job_highlights") or {}
    qualifications = highlights.get("Qualifications") or []
    for line in qualifications:
        text = text + " " + line

    posting = {
        "id": job.get("job_id") or "",
        "title": job.get("job_title") or "",
        "company": job.get("employer_name") or "",
        "publisher": job.get("job_publisher") or "",
        "link": job.get("job_apply_link") or "",
        "text": clean_text(text),
    }
    return posting


def get_page_live(page, title, country):
    """Call JSearch for one page, save it, and return its postings."""
    headers = {"X-API-Key": API_KEY}
    params = {"query": title + " jobs", "country": country, "page": page}

    start = time.time()   # time.time, not MPI.Wtime: no MPI calls in threads
    try:
        response = requests.get(API_URL, headers=headers, params=params, timeout=TIMEOUT)
    except Exception as error:
        return {"jobs": [], "error": "page " + str(page) + ": " + str(error)}
    seconds = time.time() - start

    if response.status_code != 200:
        message = "page " + str(page) + ": HTTP " + str(response.status_code)
        return {"jobs": [], "error": message + " " + response.text[:200]}

    body = response.json()
    data = body.get("data")

    # The job list may be in data directly, or in data["jobs"]
    raw_jobs = []
    if isinstance(data, list):
        raw_jobs = data
    elif isinstance(data, dict):
        raw_jobs = data.get("jobs") or []

    jobs = []
    for job in raw_jobs:
        jobs.append(make_posting(job))

    # Save the page and how long it took, for replay mode
    os.makedirs(PAGES_DIR, exist_ok=True)
    path = os.path.join(PAGES_DIR, "page_" + str(page) + ".json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"page": page, "seconds": seconds, "jobs": jobs}, f)

    return {"jobs": jobs, "error": None}


def get_page_replay(page):
    """Read one saved page and wait as long as it really took."""
    path = os.path.join(PAGES_DIR, "page_" + str(page) + ".json")
    if not os.path.exists(path):
        return {"jobs": [], "error": None}   # no saved page = no more results

    with open(path, "r", encoding="utf-8") as f:
        saved = json.load(f)

    time.sleep(saved["seconds"])   # same delay as the real request
    return {"jobs": saved["jobs"], "error": None}


def get_page(page, title, country, replay):
    if replay:
        return get_page_replay(page)
    return get_page_live(page, title, country)


@omp
def fetch_pages(pages, title, country, replay):
    """Fetch several pages at the same time, one page per thread."""
    n = len(pages)
    results = [None] * n        # shared list, each thread writes its own spot
    with omp("parallel for"):
        for i in range(n):
            results[i] = get_page(pages[i], title, country, replay)
    return results


# ---------------------------------------------------------------------------
# Main program
# ---------------------------------------------------------------------------
omp_set_num_threads(T)

# Tell rank 0 who we are, then start together with everyone
comm.send({"type": "hello", "rank": rank, "role": "fetcher", "threads": T}, dest=0)
comm.Barrier()

while True:
    task = comm.recv(source=0)
    if task["type"] == "stop":
        break

    # task["pages"] is a list of page numbers, at most T of them
    results = fetch_pages(task["pages"], task["title"], task["country"], task["replay"])

    # Put the results of all pages together (outside the omp block)
    jobs = []
    errors = []
    empty_pages = 0
    for result in results:
        if result["error"] is not None:
            errors.append(result["error"])
        if len(result["jobs"]) == 0:
            empty_pages = empty_pages + 1
        for job in result["jobs"]:
            jobs.append(job)

    comm.send({"type": "pages_done", "rank": rank, "pages": task["pages"],
               "jobs": jobs, "errors": errors, "empty_pages": empty_pages}, dest=0)
