"""
coordinator.py  (rank 0, the master)

Gives work to free workers, removes duplicates, saves postings, adds up
skill counts, measures time, draws the live display, prints the results.
It does not fetch or analyze anything.

Three run modes (one mpiexec job, MPMD). Rank 0 finds the mode itself:
  Stage 1 test:  mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 : -n R1 python fetcher.py T1
  Stage 2 test:  mpiexec -n 1 python coordinator.py --stage2 : -n R2 python analyzer.py T2
  Overall:       mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 : -n R1 python fetcher.py T1 : -n R2 python analyzer.py T2
  Add  --t1 <seconds>  anywhere in the coordinator's arguments for the 1x1 baseline time.

Messages (rank 0 -> worker):  "pages", "batch", "stop"
Messages (worker -> rank 0):  first a hello, then "pages_done" or "batch_done"

MAP OF THIS FILE (search for the "# N." banners):
   1. Settings           constants, usage text
   2. Command line       read the arguments
   3. Hello messages     every worker tells its role and threads
   4. Helpers            quit_early, duplicates, saved pool, ranking
   5. Checks             check the arguments, find the run mode
   6. Work state         all the numbers the loop keeps
   7. Live display       build_display(), draw()
   8. Main loop          hand out work, merge results
   9. Shut down          stop the workers, final redraw
  10. Results            printed after the run
"""

import sys
import os
import json
import time

import mpi4py
mpi4py.rc.thread_level = "funneled"   # only the main thread of each rank calls MPI
from mpi4py import MPI

# ---------------------------------------------------------------------------
# 1. Settings
# ---------------------------------------------------------------------------
LIVE_IN_PLACE = True    # True: redraw the display in place. False: print a new copy every 2 seconds.
REQUEST_GAP = 0.5       # seconds between request starts: a politeness delay, as real web crawlers use,
                        # so the API is not overloaded (free plan rate limit)

POSTINGS_FILE = os.path.join("data", "postings.json")
PER_PAGE = 10           # JSearch gives 10 postings per page
MAX_PAGE = 50           # JSearch has pages 1 to 50
PER_THREAD = 5          # postings per analyzer thread: batch size = PER_THREAD * T
BAR = 20                # width of every bar
WIDTH = 79              # every display line has this width
TOP_LIVE = 10           # skills shown in the live display
TOP_FINAL = 20          # skills shown in the results

USAGE = ('Usage:\n'
         '  Stage 1 test:  mpiexec -n 1 python coordinator.py "<job title>" <country> <count> [--t1 S] : -n R python fetcher.py T\n'
         '  Stage 2 test:  mpiexec -n 1 python coordinator.py --stage2 [--t1 S] : -n R python analyzer.py T\n'
         '  Overall:       mpiexec -n 1 python coordinator.py "<job title>" <country> <count> [--t1 S] : -n R python fetcher.py T : -n R python analyzer.py T')

comm = MPI.COMM_WORLD
size = comm.Get_size()

if os.name == "nt":
    os.system("")       # turns on ANSI escape codes in Windows terminals

# ---------------------------------------------------------------------------
# 2. Command line (checked later, after the workers have reported)
# ---------------------------------------------------------------------------
args = sys.argv[1:]
stage2_flag = False
t1 = None               # 1x1 baseline time in seconds, or None
plain = []              # title, country, count
arg_error = ""
i = 0
while i < len(args):
    if args[i] == "--stage2":
        stage2_flag = True
    elif args[i] == "--t1":
        i = i + 1
        try:
            t1 = float(args[i])
            if t1 <= 0:
                raise ValueError
        except (IndexError, ValueError):
            arg_error = "Error: --t1 must be followed by a number, like --t1 12.4"
    elif args[i].startswith("--"):
        arg_error = f"Error: unknown option {args[i]}"
    else:
        plain.append(args[i])
    i = i + 1

# ---------------------------------------------------------------------------
# 3. Every worker tells rank 0 its role and thread count
# ---------------------------------------------------------------------------
role_of = {}
threads_of = {}
python_of = {}
gil_on_of = {}
key_missing = False
for i in range(size - 1):
    msg = comm.recv(source=MPI.ANY_SOURCE)
    if not msg.get("has_key", True):
        key_missing = True      # a fetcher could not find JSEARCH_KEY
    role_of[msg["rank"]] = msg["role"]
    threads_of[msg["rank"]] = msg["threads"]
    python_of[msg["rank"]] = msg["python"]
    gil_on_of[msg["rank"]] = msg["gil_on"]

fetchers = [r for r in sorted(role_of) if role_of[r] == "fetcher"]
analyzers = [r for r in sorted(role_of) if role_of[r] == "analyzer"]


# ---------------------------------------------------------------------------
# 4. Helpers
# ---------------------------------------------------------------------------
def quit_early(message):
    """Print the problem and the usage, stop every worker, leave."""
    comm.Barrier()                      # workers wait at this barrier
    for r in role_of:
        comm.send({"type": "stop"}, dest=r)
    print(message, flush=True)
    print(USAGE, flush=True)
    sys.exit(0)


def keys_of(job):
    """A posting is a duplicate if its job id or its title + company was seen."""
    keys = [job["title"].lower() + "|" + job["company"].lower()]
    if job.get("job_id", "") != "":     # old saved postings have no job id
        keys.append("id:" + job["job_id"])
    return keys


def is_new(job, seen):
    """True if none of the posting's keys is in seen. Then add the keys."""
    for key in keys_of(job):
        if key in seen:
            return False
    for key in keys_of(job):
        seen.add(key)
    return True


def load_pool():
    """Read the saved postings, [] if there is no file yet."""
    if not os.path.exists(POSTINGS_FILE):
        return []
    with open(POSTINGS_FILE, "r", encoding="utf-8") as f:
        pool = json.load(f)
    if isinstance(pool, dict):          # old file format: {"title": ..., "postings": [...]}
        pool = pool["postings"]
    return pool


def save_to_pool(new_postings):
    """Add new postings to the saved ones. Return [how many were new, pool size].

    Old postings stay and duplicates are skipped, so the file never gets smaller.
    """
    pool = load_pool()
    seen = set()
    for job in pool:
        is_new(job, seen)
    added = 0
    for job in new_postings:
        if is_new(job, seen):
            pool.append(job)
            added += 1
    if added > 0:
        os.makedirs("data", exist_ok=True)
        with open(POSTINGS_FILE, "w", encoding="utf-8") as f:
            json.dump(pool, f)
    return [added, len(pool)]


def make_ranking():
    """Skills as [count, name], most common first, ties by name."""
    ranking = [[number, skill] for skill, number in skill_counts.items()]
    ranking.sort(key=lambda item: (-item[0], item[1]))
    return ranking


def make_bar(part, whole):
    """A bar like [#####---------------], BAR characters wide."""
    filled = 0
    if whole > 0:
        filled = int(round(BAR * part / whole))
    return "[" + "#" * filled + "-" * (BAR - filled) + "]"


def per_thread_text(numbers):
    """[3, 2] -> "t0:3 t1:2" """
    return " ".join(f"t{k}:{n}" for k, n in enumerate(numbers))


# ---------------------------------------------------------------------------
# 5. Check the command line, find the run mode
# ---------------------------------------------------------------------------
title = ""
country = ""
count = 0
if arg_error != "":
    quit_early(arg_error)
if stage2_flag:
    mode = "stage2"
    if len(plain) > 0:
        quit_early("Error: --stage2 takes no title, country or count.")
    if len(fetchers) > 0:
        quit_early("Error: --stage2 uses analyzers only. Remove the fetchers.")
    if len(analyzers) == 0:
        quit_early("Error: --stage2 needs analyzers.")
    if len(load_pool()) == 0:
        quit_early(f"Error: {POSTINGS_FILE} is missing or has no postings. Do a live run first.")
else:
    if len(plain) != 3:
        quit_early('Error: a live run needs a title, a country (2 letters) and a count.')
    title = plain[0]
    country = plain[1].lower()
    if len(country) != 2 or not country.isalpha():
        quit_early("Error: the country must be a 2-letter code, like ph or us.")
    if not plain[2].isdigit() or int(plain[2]) < 1:
        quit_early("Error: the count must be a whole number, 1 or more.")
    count = int(plain[2])
    if len(fetchers) == 0:
        quit_early("Error: a live run needs fetchers. Analyzers alone cannot get postings.")
    if len(analyzers) > 0:
        mode = "overall"
    else:
        mode = "stage1"
if key_missing:
    quit_early("Error: JSEARCH_KEY not found. Put JSEARCH_KEY=your_key in .env.")

R1 = len(fetchers)
R2 = len(analyzers)
T1 = threads_of[fetchers[0]] if fetchers else 0     # threads per fetcher
T2 = threads_of[analyzers[0]] if analyzers else 0   # threads per analyzer
p1 = sum(threads_of[r] for r in fetchers)           # parallel workers in stage 1 (processes x threads)
p2 = sum(threads_of[r] for r in analyzers)          # parallel workers in stage 2

errors = []             # problems and warnings, printed in the results

# Python version and GIL state of the workers, shown in the display and the results
if len(set(python_of.values())) == 1:
    python_text = "Python " + list(python_of.values())[0]
else:
    python_text = "Python mixed"
if len(set(gil_on_of.values())) == 1:
    gil_text = "GIL: on" if list(gil_on_of.values())[0] else "GIL: off"
else:
    gil_text = "GIL: mixed"
if len(set(python_of.values())) > 1 or len(set(gil_on_of.values())) > 1:
    details = ", ".join(f"rank {r}: {python_of[r]} GIL {'on' if gil_on_of[r] else 'off'}" for r in sorted(python_of))
    errors.append("Warning: workers do not use the same Python or GIL state (" + details + "). Timings will not be comparable.")
if 1 + p1 + p2 > os.cpu_count():
    errors.append(f"Warning: 1 + {p1} + {p2} = {1 + p1 + p2} workers, but only {os.cpu_count()} CPU cores. "
                  "Timings will not be reliable.")


# ---------------------------------------------------------------------------
# 6. Work state
# ---------------------------------------------------------------------------
postings = []       # unique postings of this run (stage 2 test: the saved pool)
queue = []          # postings waiting for an analyzer
if mode == "stage2":
    postings = load_pool()
    queue = list(postings)

pages_left = []            # page numbers waiting for a fetcher
if mode != "stage2":        # fixed page list: pages 1..N, N = count / 10 rounded up
    pages_left = list(range(1, min((count + PER_PAGE - 1) // PER_PAGE, MAX_PAGE) + 1))
sent_pages = 0             # pages handed out so far (sets each page's start time)
pages_done = 0             # pages that worked
gave_up = False            # True after 3 failed pages in a row
fail_streak = 0            # failed pages in a row, reset by a good page
failed_pages = []          # [rank, page, thread, reason]
request_times = []         # seconds each page request took (without the politeness wait)
seen = set()               # keys of postings of this run
saved_new = 0              # postings added to the pool by this run
pool_size = 0

skill_counts = {}          # skill -> number of postings that ask for it
analyzed = 0               # postings analyzed so far
sent_postings = 0          # postings handed to analyzers so far
batch_number = 0

# one record per worker: what it does now and what it has done
workers = {}
for r in sorted(role_of):
    workers[r] = {"role": role_of[r], "threads": threads_of[r], "pages": [], "batch": "",
                  "tasks": 0, "items": 0, "per_thread": [0] * threads_of[r]}

# master-worker bookkeeping: who is free, how many are working
idle_fetchers = list(fetchers)
idle_analyzers = list(analyzers)
busy_fetchers = 0
busy_analyzers = 0

# timing
stage1_done = (mode == "stage2")
stage1_end = 0.0
stage2_start = 0.0         # set when the first batch is sent (stage 2 overlaps stage 1)
started_stage2 = False
finished = False
t_end = 0.0

# live display
last_draw = 0.0
drawn = False


# ---------------------------------------------------------------------------
# 7. Live display (rank 0 only). Same number of lines at every redraw.
# ---------------------------------------------------------------------------
def fit(line):
    """Cut or pad a line to exactly WIDTH characters."""
    return line[:WIDTH].ljust(WIDTH)


def elapsed_text():
    """Seconds since the start, frozen when the run is finished."""
    end = t_end if finished else MPI.Wtime()
    return "%.1fs" % (end - t0)


def now_text(r):
    """What worker r is doing now."""
    w = workers[r]
    if finished:
        return "finished"
    if w["role"] == "fetcher":
        if len(w["pages"]) == 0:
            return "waiting"
        if w["threads"] <= 2:
            return "   ".join(f"t{k}: page {p}" for k, p in enumerate(w["pages"]))
        return " ".join(f"t{k}:p{p}" for k, p in enumerate(w["pages"]))
    if w["batch"] == "":
        return "waiting for postings"
    return w["batch"]


def plural_pages(n):
    return "page" if n == 1 else "pages"


def done_text(r):
    """What worker r has finished so far."""
    w = workers[r]
    if w["role"] == "fetcher":
        pages = f"{w['items']} {plural_pages(w['items'])}"
        full = "%-12s(%s)" % (pages, per_thread_text(w["per_thread"]))
        if len(full) <= WIDTH - 50:         # 50 = width of the Rank, Role and Now columns
            return full
        return f"{pages} ({'/'.join(str(n) for n in w['per_thread'])})"
    return f"{w['items']} postings"


def build_display():
    """All lines of the live display."""
    lines = []

    # 1. header (two lines: the mode with Python and GIL, then the run)
    names = {"stage1": "STAGE 1 TEST", "stage2": "STAGE 2 TEST", "overall": "OVERALL"}
    lines.append(f"Job Tech Analyzer | {names[mode]} | {python_text} | {gil_text}")
    if mode == "stage2":
        head = f"saved pool, {len(postings)} postings"
    else:
        head = f'"{title}" {country} {count}'
    if R1 > 0:
        head += f" | fetchers {R1}x{T1}"
    if R2 > 0:
        head += f" | analyzers {R2}x{T2}"
    lines.append(head)

    # 2. stage 1 line
    if mode != "stage2":
        total = sent_pages + len(pages_left)
        line = "S1 %s %d/%d pages | %d unique postings" % (make_bar(pages_done, total), pages_done, total, len(postings))
        if mode == "stage1":
            line += " | " + elapsed_text()
        if stage1_done:
            line += "  DONE"
        lines.append(line)

    # 3. stage 2 line
    if mode != "stage1":
        line = "S2 %s %d/%d analyzed | %s" % (make_bar(analyzed, len(postings)), analyzed, len(postings), elapsed_text())
        if finished:
            line += "  DONE"
        lines.append(line)

    # 4. workers
    lines.append("")
    lines.append("Workers")
    lines.append("%-6s%-10s%-34s%s" % ("Rank", "Role", "Now", "Done"))
    for r in fetchers + analyzers:
        lines.append("%-6d%-10s%-34s%s" % (r, workers[r]["role"], now_text(r)[:33], done_text(r)))

    # 5. top skills (not in a stage 1 test)
    if mode != "stage1":
        lines.append("")
        lines.append("Top skills (live)")
        ranking = make_ranking()
        for place in range(TOP_LIVE):
            if place < len(ranking):
                number, skill = ranking[place]
                share = 100 * number / analyzed
                lines.append("%2d  %-16s %s %3d  %5.1f%%" % (place + 1, skill, make_bar(number, analyzed), number, share))
            else:
                lines.append("%2d  -" % (place + 1))
    return [fit(line) for line in lines]


def draw(final=False):
    """Draw the display. At most once every 0.2 s (2 s if not in place), always when final."""
    global last_draw, drawn
    now = time.time()
    gap = 0.2 if LIVE_IN_PLACE else 2.0
    if not final and now - last_draw < gap:
        return
    last_draw = now
    lines = build_display()
    text = ""
    if LIVE_IN_PLACE:
        if drawn:
            text += "\x1b[%dA" % len(lines)         # move the cursor up to the first line
        for line in lines:
            text += line + "\x1b[K\n"
    else:
        if drawn:
            text += "\n"
        text += "\n".join(lines) + "\n"
    sys.stdout.write(text)
    sys.stdout.flush()
    drawn = True


# ---------------------------------------------------------------------------
# 8. Start together, then the master-worker loop
# ---------------------------------------------------------------------------
comm.Barrier()                  # barrier: everyone starts at the same moment
t0 = MPI.Wtime()                # timing
run_start = time.time()         # start times of the pages are counted from here

while True:
    # Step 2 - send pages to free fetchers (one page per thread)
    while len(idle_fetchers) > 0 and len(pages_left) > 0:
        r = idle_fetchers.pop(0)
        give = pages_left[:threads_of[r]]
        pages_left = pages_left[threads_of[r]:]
        starts = []
        for page in give:
            starts.append(run_start + sent_pages * REQUEST_GAP)     # politeness delay
            sent_pages += 1
        comm.send({"type": "pages", "pages": give, "starts": starts, "title": title,
                   "country": country}, dest=r)
        workers[r]["pages"] = give
        busy_fetchers += 1

    # Step 3 - stage 1 ends when nothing is left to hand out and no fetcher is busy
    if not stage1_done and len(pages_left) == 0 and busy_fetchers == 0:
        stage1_done = True
        stage1_end = MPI.Wtime()
        saved_new, pool_size = save_to_pool(postings)      # add this run's postings to the saved pool

    # Step 4 - send batches to free analyzers. Pipeline overlap:
    # this starts while stage 1 is still running.
    while (len(idle_analyzers) > 0 and len(queue) > 0
           and (len(queue) >= PER_THREAD * threads_of[idle_analyzers[0]] or stage1_done)):
        r = idle_analyzers.pop(0)
        batch_size = PER_THREAD * threads_of[r]       # equal share for every thread of this analyzer
        batch = queue[:batch_size]
        queue = queue[batch_size:]
        texts = [job["text"] for job in batch]
        if not started_stage2:
            started_stage2 = True
            stage2_start = MPI.Wtime()
        comm.send({"type": "batch", "texts": texts}, dest=r)
        batch_number += 1
        workers[r]["batch"] = f"batch {batch_number} (postings {sent_postings + 1}-{sent_postings + len(batch)})"
        sent_postings += len(batch)
        busy_analyzers += 1

    # Step 5 - done when stage 1 is finished and no batch is left
    if stage1_done and busy_analyzers == 0 and len(queue) == 0:
        break

    draw()

    # Step 6 - wait for a result from any worker
    msg = comm.recv(source=MPI.ANY_SOURCE)
    r = msg["rank"]

    # Step 7 - merge the result
    if msg["type"] == "pages_done":
        # a fetcher finished its pages
        busy_fetchers -= 1
        idle_fetchers.append(r)
        workers[r]["pages"] = []
        workers[r]["tasks"] += 1
        for res in msg["results"]:
            request_times.append(res["seconds"])
            if res["error"] != "":
                # a failed page is not a page done, and not an empty page
                failed_pages.append([r, res["page"], res["thread"], res["error"]])
                fail_streak += 1
                if fail_streak >= 3 and not gave_up:
                    gave_up = True      # stop handing out pages, go on with the postings we have
                    pages_left = []
                    errors.append("Error: 3 page requests failed in a row. Check JSEARCH_KEY and your internet connection.")
                continue
            fail_streak = 0
            pages_done += 1
            workers[r]["items"] += 1
            workers[r]["per_thread"][res["thread"]] += 1

            # remove duplicates; keep every posting of the fetched pages, even past the count
            for job in res["jobs"]:
                if is_new(job, seen):
                    postings.append(job)
                    if mode == "overall":
                        queue.append(job)

    else:   # "batch_done": an analyzer finished a batch
        busy_analyzers -= 1
        idle_analyzers.append(r)
        workers[r]["batch"] = ""
        workers[r]["tasks"] += 1
        workers[r]["items"] += msg["number"]
        for k in range(len(msg["per_thread"])):
            workers[r]["per_thread"][k] += msg["per_thread"][k]
        analyzed += msg["number"]
        # combine the skill counts from all analyzers
        for skill, number in msg["counts"].items():
            skill_counts[skill] = skill_counts.get(skill, 0) + number

t_end = MPI.Wtime()


# ---------------------------------------------------------------------------
# 9. Shut down
# ---------------------------------------------------------------------------
for r in role_of:
    comm.send({"type": "stop"}, dest=r)
finished = True
draw(final=True)
print(flush=True)


# ---------------------------------------------------------------------------
# 10. Results
# ---------------------------------------------------------------------------
def row(name, setting, seconds, workers_used):
    """Print one line of the timing table. speedup = T1 / Tp, efficiency = speedup / workers"""
    speedup = "n/a"
    efficiency = "n/a"
    if t1 is None and workers_used == 1:
        speedup = "1.00"            # this run is the 1x1 baseline
        efficiency = "100%"
    elif t1 is not None:
        speedup = "%.2f" % (t1 / seconds)
        efficiency = "%.0f%%" % (100 * t1 / seconds / workers_used)
    print("%-10s %-10s %10.3f %10s %12s" % (name, setting, seconds, speedup, efficiency), flush=True)


print("=" * 78, flush=True)
print("RESULTS", flush=True)
print("=" * 78, flush=True)

print(f"{python_text} | {gil_text}", flush=True)

# postings and the saved pool
if mode == "stage2":
    print(f"Postings: {len(postings)} (saved pool)", flush=True)
else:
    print(f"Postings: {len(postings)} unique (asked for {count}) from {pages_done} pages", flush=True)
    if saved_new > 0:
        print(f"Saved to pool: {saved_new} new (pool now has {pool_size} postings)", flush=True)
    else:
        print("Saved to pool: 0 new (already in pool)", flush=True)

# failed pages, errors, warnings
if mode == "stage2":
    pass                        # no pages are fetched in a stage 2 test
elif len(failed_pages) == 0:
    print("Failed pages: none", flush=True)
else:
    print(f"Failed pages: {len(failed_pages)}", flush=True)
    for rank_no, page, thread, reason in failed_pages:
        print(f"  rank {rank_no}, page {page} (t{thread}): {reason}", flush=True)
if mode != "stage2" and len(request_times) > 0:
    print("Request time per page: min %.1fs, avg %.1fs, max %.1fs" % (
        min(request_times), sum(request_times) / len(request_times), max(request_times)), flush=True)
for text in errors:
    print(text, flush=True)

# skill ranking (stage 2 test and overall)
if mode != "stage1" and analyzed > 0:
    ranking = make_ranking()
    if mode == "stage2":
        print("\nTop 20 skills (all saved postings)", flush=True)
    else:
        print(f'\nTop 20 skills for "{title}" ({country})', flush=True)
    print("%-6s%-18s%8s%9s" % ("Rank", "Skill", "Postings", "Share"), flush=True)
    for place, (number, skill) in enumerate(ranking[:TOP_FINAL], 1):
        share = 100 * number / analyzed
        print("%-6d%-18s%8d%9s   %s" % (place, skill, number, "%.1f%%" % share, make_bar(number, analyzed)), flush=True)
    if len(ranking) > TOP_FINAL:
        print(f"({len(ranking) - TOP_FINAL} more skills found)", flush=True)

# performance: exactly one row
print("\nPerformance", flush=True)
print("%-10s %-10s %10s %10s %12s" % ("Stage", "R x T", "Time (s)", "Speedup", "Efficiency"), flush=True)
if mode == "stage1":
    row("Stage 1", f"{R1} x {T1}", stage1_end - t0, p1)
elif mode == "stage2":
    row("Stage 2", f"{R2} x {T2}", t_end - stage2_start, p2)
else:
    # the 1x1 + 1x1 baseline already uses 2 workers, so divide by (p1 + p2) / 2
    row("Overall", f"{R1}x{T1}+{R2}x{T2}", t_end - t0, (p1 + p2) / 2)

# work done by each worker
print("\nWork done", flush=True)
print("%-6s%-10s%-9s%-8s%-15s%s" % ("Rank", "Role", "Threads", "Tasks", "Items", "Per thread"), flush=True)
for r in fetchers + analyzers:
    w = workers[r]
    unit = plural_pages(w["items"]) if w["role"] == "fetcher" else "postings"
    print("%-6d%-10s%-9d%-8d%-15s%s" % (r, w["role"], w["threads"], w["tasks"],
                                        f"{w['items']} {unit}", per_thread_text(w["per_thread"])), flush=True)
