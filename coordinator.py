"""
coordinator.py  (rank 0, the master)

Gives work to free workers, removes duplicates, adds up skill counts,
measures time. It does not fetch or analyze anything.

Flow (read the file top to bottom):
  1. Read the command line.
  2. Collect each worker's role and thread count (fetcher or analyzer).
  3. Set up the work state and the screen helpers.
  4. Master-worker loop: hand out pages to fetchers, batches to analyzers,
     then merge whatever result comes back first.
  5. Stop the workers, save postings, print ranking and timing table.

Messages (rank 0 -> worker):  "pages", "batch", "stop"
Messages (worker -> rank 0):  "pages_done", "batch_done"

MPMD: one mpiexec job, three program files:
  mpiexec -n 1 python coordinator.py "Data Analyst in manila" 100 : -n 2 python fetcher.py 2 : -n 2 python analyzer.py 2
  the place goes in the title text ("... in manila"); there is no country argument
  (replay) add --replay      (speedup) add --t1 ...      (stage 2 test) --stage2 data/postings.json
"""

import sys
import os
import json
import time

import mpi4py
mpi4py.rc.thread_level = "funneled"   # only the main thread calls MPI
from mpi4py import MPI

comm = MPI.COMM_WORLD
size = comm.Get_size()

PAGES_DIR = os.path.join("data", "pages")
POSTINGS_FILE = os.path.join("data", "postings.json")
PER_PAGE = 10     # JSearch gives 10 postings per page
MAX_PAGE = 50     # JSearch has pages 1 to 50
BATCH = 5         # postings sent to an analyzer at once

# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------
args = sys.argv[1:]
replay = False
stage2_file = None
t1 = []
plain = []
i = 0
while i < len(args):
    if args[i] == "--replay":
        replay = True
    elif args[i] == "--stage2":
        stage2_file = args[i + 1]
        i = i + 1
    elif args[i] == "--t1":
        while i + 1 < len(args) and not args[i + 1].startswith("--"):
            t1.append(float(args[i + 1]))
            i = i + 1
    else:
        plain.append(args[i])
    i = i + 1

title = ""
count = 0
if stage2_file is None:
    title = plain[0]            # arguments: "job title" count
    count = int(plain[1])

# title filter: the role is the part of the phrase before the first " in "
role = title
place = title.lower().find(" in ")
if place >= 0:
    role = title[:place]
role_words = role.lower().split()

# ---------------------------------------------------------------------------
# Every worker tells rank 0 its role and thread count
# ---------------------------------------------------------------------------
role_of = {}
threads_of = {}
for i in range(size - 1):
    msg = comm.recv(source=MPI.ANY_SOURCE)
    role_of[msg["rank"]] = msg["role"]
    threads_of[msg["rank"]] = msg["threads"]

fetchers = [r for r in sorted(role_of) if role_of[r] == "fetcher"]
analyzers = [r for r in sorted(role_of) if role_of[r] == "analyzer"]

# Which test? stage 1 alone, stage 2 alone, or the full pipeline
if len(analyzers) == 0:
    mode = "stage1"
elif len(fetchers) == 0:
    mode = "stage2"
else:
    mode = "pipeline"

T1 = threads_of[fetchers[0]] if fetchers else 0     # threads per fetcher
T2 = threads_of[analyzers[0]] if analyzers else 0   # threads per analyzer
p1 = len(fetchers) * T1     # parallel workers in stage 1 (processes x threads)
p2 = len(analyzers) * T2    # parallel workers in stage 2

# ---------------------------------------------------------------------------
# Work state
# ---------------------------------------------------------------------------
postings = []       # unique postings
queue = []          # postings waiting for an analyzer
if mode == "stage2":
    # stage 2 alone: skip fetching, analyze the postings saved by an earlier live run
    with open(stage2_file, "r", encoding="utf-8") as f:
        saved = json.load(f)
    title = saved["title"]
    postings = saved["postings"]
    count = len(postings)
    queue = list(postings)

pages_left = []            # page numbers waiting for a fetcher
if mode != "stage2" and not replay and os.path.exists(PAGES_DIR):
    # live run: delete old saved pages, so a replay never mixes searches
    for name in os.listdir(PAGES_DIR):
        if name.startswith("page_") and name.endswith(".json"):
            os.remove(os.path.join(PAGES_DIR, name))
if replay and mode != "stage2":
    # replay: fetch every saved page, whatever number was typed
    for name in os.listdir(PAGES_DIR):
        if name.startswith("page_") and name.endswith(".json"):
            pages_left.append(int(name[5:-5]))
    pages_left.sort()
next_page = 1              # live: next page number to ask for
more_results = True        # False after an empty page
pages_done = 0
busy_pages = 0             # pages being fetched right now (for the screen)
errors = []                # failed requests, printed at the end
seen = set()               # (title, company) keys, for removing duplicates
skipped = 0                # postings dropped because the title does not match the role

skill_counts = {}          # skill -> number of postings that ask for it
analyzed = 0               # postings analyzed so far

# master-worker bookkeeping: who is free, how many are working
idle_fetchers = list(fetchers)
idle_analyzers = list(analyzers)
busy_fetchers = 0
busy_analyzers = 0

# timing for the speedup table
stage1_done = (mode == "stage2")
stage1_end = 0.0
stage2_start = 0.0         # set when the first batch is sent (stage 2 overlaps stage 1)
started_stage2 = False

doing = {r: "waiting" for r in fetchers + analyzers}   # rank -> what it works on (for the screen)
done_items = {r: 0 for r in fetchers + analyzers}      # rank -> pages or postings finished


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def bar(share, width):
    filled = int(round(share * width))
    return "[" + "#" * filled + "-" * (width - filled) + "]"   # plain ASCII, safe on Windows


def make_ranking():
    """Skills as [count, name], most common first."""
    ranking = [[count, skill] for skill, count in skill_counts.items()]
    ranking.sort(reverse=True)
    return ranking


def draw_screen(now):
    """Live screen. Only rank 0 draws, from information it already has."""
    lines = []
    lines.append(f"Job Tech Analyzer - {title}, asked for {count}, "
                 f"unique found {len(postings)}     Elapsed: {now - t0:.1f} s")
    lines.append(f"Stage 1: {len(fetchers)} x {T1}    Stage 2: {len(analyzers)} x {T2}")
    lines.append("")
    if len(fetchers) > 0:
        total = pages_done + len(pages_left) + busy_pages
        lines.append(f"Stage 1  pages     {bar(pages_done / max(total, 1), 20)}  {pages_done} / {total}")
    if len(analyzers) > 0:
        target = max(count, len(postings))
        if stage1_done:
            target = len(postings)
        lines.append(f"Stage 2  postings  {bar(analyzed / max(target, 1), 20)}  {analyzed} / {target}")
    lines.append("")
    for r in fetchers + analyzers:
        lines.append("  rank %-3d %-9s %-22s done: %d" % (r, role_of[r], doing[r], done_items[r]))
    lines.append("")
    if len(analyzers) > 0:
        lines.append("Top skills (share of postings analyzed so far)")
        ranking = make_ranking()
        for place in range(min(10, len(ranking))):
            share = ranking[place][0] / analyzed
            lines.append("  %-16s %s %3d%%" % (ranking[place][1], bar(share, 20), 100 * share))

    try:
        rows = os.get_terminal_size(screen.fileno()).lines - 1
    except OSError:
        rows = 24
    text = "\033[H"                          # go to the top-left corner
    for line in lines[:rows]:                # cut lines that do not fit
        text = text + line + "\033[K\n"      # write over the old line
    screen.write(text + "\033[J")            # clear anything below
    screen.flush()


# ---------------------------------------------------------------------------
# Start together, then master-worker loop
# ---------------------------------------------------------------------------
comm.Barrier()                  # barrier: everyone starts at the same moment
t0 = MPI.Wtime()                # timing

# live screen: write straight to the terminal, because mpiexec output
# comes in pieces and breaks redrawing
if os.name == "nt":
    os.system("")                # Windows console understands ANSI codes
    terminal_name = "CONOUT$"
else:
    terminal_name = "/dev/tty"
try:
    screen = open(terminal_name, "w", encoding="utf-8")
except OSError:
    screen = sys.stdout
screen.write("\033[?1049h\033[?25l")   # full-screen mode, hide the cursor
draw_screen(t0)
last_draw = time.time()

while True:
    # Step 1 - plan pages (live only): keep every fetcher busy, asking for
    # enough pages to cover the missing postings, counting pages in flight
    # as 10 postings each
    if not replay and not stage1_done and more_results:
        free_threads = sum(threads_of[r] for r in idle_fetchers)
        missing = count - len(postings) - (len(pages_left) + busy_pages) * PER_PAGE
        if missing > 0:
            extra = (missing + PER_PAGE - 1) // PER_PAGE
            extra = max(extra, free_threads - len(pages_left))    # one page per free thread
            while extra > 0 and next_page <= MAX_PAGE:
                pages_left.append(next_page)
                next_page += 1
                extra -= 1

    # Step 2 - send pages to free fetchers (one page per thread)
    while len(idle_fetchers) > 0 and len(pages_left) > 0:
        r = idle_fetchers.pop(0)
        give = pages_left[:threads_of[r]]
        pages_left = pages_left[threads_of[r]:]
        comm.send({"type": "pages", "pages": give, "title": title,
                   "replay": replay}, dest=r)
        busy_fetchers += 1
        busy_pages += len(give)
        doing[r] = f"pages {give}"

    # Step 3 - stage 1 ends when nothing is left to hand out and no fetcher is busy
    if not stage1_done and len(pages_left) == 0 and busy_fetchers == 0:
        stage1_done = True
        stage1_end = MPI.Wtime()

    # Step 4 - send batches to free analyzers. Pipeline overlap:
    # this starts while stage 1 is still running.
    while len(idle_analyzers) > 0 and len(queue) > 0 and (len(queue) >= BATCH or stage1_done):
        r = idle_analyzers.pop(0)
        batch = queue[:BATCH]
        queue = queue[BATCH:]
        texts = [job["text"] for job in batch]
        if not started_stage2:
            started_stage2 = True
            stage2_start = MPI.Wtime()
        comm.send({"type": "batch", "texts": texts}, dest=r)
        busy_analyzers += 1
        doing[r] = f"{len(batch)} postings"

    # Step 5 - done when stage 1 is finished and no batch is left
    if stage1_done and busy_analyzers == 0 and (len(analyzers) == 0 or len(queue) == 0):
        break

    # Step 6 - wait for a result from any worker, redrawing the screen while we wait
    while not comm.Iprobe(source=MPI.ANY_SOURCE):
        if time.time() - last_draw > 0.25:
            draw_screen(MPI.Wtime())
            last_draw = time.time()
        time.sleep(0.001)
    msg = comm.recv(source=MPI.ANY_SOURCE)
    r = msg["rank"]

    # Step 7 - merge the result
    if msg["type"] == "pages_done":
        # a fetcher finished its pages
        busy_fetchers -= 1
        idle_fetchers.append(r)
        doing[r] = "waiting"
        done_items[r] += len(msg["pages"])
        busy_pages -= len(msg["pages"])
        pages_done += len(msg["pages"])
        for error in msg["errors"]:
            errors.append(f"rank {r}: {error}")
        if msg["empty_pages"] > 0:
            more_results = False

        # filter by title, remove duplicates (same title + company);
        # keep every posting of pages already fetched, even past the count
        new_found = 0
        for job in msg["jobs"]:
            key = job["title"].lower() + "|" + job["company"].lower()
            matches = all(word in job["title"].lower() for word in role_words)
            if not matches:
                skipped += 1
            elif key not in seen:
                seen.add(key)
                postings.append(job)
                queue.append(job)
                new_found += 1
        if new_found == 0 and len(msg["jobs"]) > 0:
            more_results = False      # only repeated jobs: stop spending API credits
        if not replay and len(postings) >= count:
            pages_left = []           # enough: stop handing out new pages

    else:   # "batch_done": an analyzer finished a batch
        busy_analyzers -= 1
        idle_analyzers.append(r)
        doing[r] = "waiting"
        done_items[r] += msg["number"]
        analyzed += msg["number"]
        # combine the skill counts from all analyzers
        for skill, number in msg["counts"].items():
            skill_counts[skill] = skill_counts.get(skill, 0) + number

t_end = MPI.Wtime()

# ---------------------------------------------------------------------------
# Shut down
# ---------------------------------------------------------------------------
for r in role_of:
    comm.send({"type": "stop"}, dest=r)

# live run: save the postings for the stage 2 test
if len(fetchers) > 0 and not replay:
    with open(POSTINGS_FILE, "w", encoding="utf-8") as f:
        json.dump({"title": title, "postings": postings}, f)

# show the finished screen for 2 seconds, then leave full-screen mode
draw_screen(t_end)
time.sleep(2)
screen.write("\033[?25h\033[?1049l")
screen.flush()

# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------
if analyzed > 0:
    ranking = make_ranking()
    print("\nSkill ranking (" + str(analyzed) + " postings)")
    for place, (number, skill) in enumerate(ranking, 1):
        print("%3d. %-18s %5.1f%%  (%d)" % (place, skill, 100 * number / analyzed, number))
if len(fetchers) > 0:
    label = "Unique postings"
    if len(analyzers) > 0:
        label = "Postings analyzed"
    print(f"\n{label}: {len(postings)} (asked for {count}) from {pages_done} pages")
    print(f"Skipped (title does not match '{role}'): {skipped}")


def row(name, setting, seconds, base, workers):
    """Print one line of the timing table. speedup = T1 / Tp, efficiency = speedup / workers"""
    speedup = "n/a"
    efficiency = "n/a"
    if base is None and workers == 1:
        speedup = "1.00"            # this run is the 1x1 baseline
        efficiency = "100%"
    elif base is not None:
        speedup = "%.2f" % (base / seconds)
        efficiency = "%.0f%%" % (100 * base / seconds / workers)
    print("%-10s %-10s %10.3f %10s %12s" % (name, setting, seconds, speedup, efficiency))


def base_of(k):
    """Baseline time k from --t1 (0 stage 1, 1 stage 2, 2 overall), or None."""
    return t1[k] if len(t1) > k else None


# timing table: which rows depend on the test mode
print("\n%-10s %-10s %10s %10s %12s" % ("Stage", "R x T", "Time (s)", "Speedup", "Efficiency"))
if mode == "stage1":
    row("Stage 1", f"{len(fetchers)} x {T1}", t_end - t0, base_of(0), p1)
elif mode == "stage2":
    row("Stage 2", f"{len(analyzers)} x {T2}", t_end - t0, base_of(0), p2)
else:
    row("Stage 1", f"{len(fetchers)} x {T1}", stage1_end - t0, base_of(0), p1)
    row("Stage 2", f"{len(analyzers)} x {T2}", t_end - stage2_start, base_of(1), p2)
    # the 1x1 + 1x1 baseline already uses 2 workers, so divide by (p1 + p2) / 2
    row("Overall", "both", t_end - t0, base_of(2), (p1 + p2) / 2)

if len(errors) > 0:
    print("\nFailed requests:")
    for error in errors:
        print(f"  {error}")
