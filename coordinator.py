"""
coordinator.py  (rank 0, the manager)

Hands out work, removes duplicate postings, adds up the skill counts,
measures time, and prints the results. It does not fetch or analyze anything.

How to run (always from the project folder):

  Full pipeline (live, collects real data):
    mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 : -n 2 python fetcher.py 2 : -n 4 python analyzer.py 2

  Stage 1 test (replay):
    mpiexec -n 1 python coordinator.py "Data Analyst" ph 100 --replay : -n 4 python fetcher.py 1

  Stage 2 test (saved postings):
    mpiexec -n 1 python coordinator.py --stage2 data/postings.json : -n 4 python analyzer.py 1

Options:
  --replay          use the saved pages instead of calling the API
  --quiet           turn off the live screen (it is on by default)
  --batch N         postings per batch sent to an analyzer (default 5)
  --t1 A            1x1 time of this stage, to print speedup and efficiency
  --t1 A B C        full pipeline: 1x1 times of stage 1, stage 2 and overall
  --stage2 FILE     stage 2 test: analyze the postings saved in FILE
"""

import sys
import os
import time
import json

import mpi4py
mpi4py.rc.thread_level = "funneled"
from mpi4py import MPI

# Print the bar characters (█ ░) safely on Windows too
sys.stdout.reconfigure(encoding="utf-8")

comm = MPI.COMM_WORLD
rank = comm.Get_rank()
size = comm.Get_size()

DATA_DIR = "data"
PAGES_DIR = os.path.join(DATA_DIR, "pages")
INFO_FILE = os.path.join(PAGES_DIR, "info.json")
POSTINGS_FILE = os.path.join(DATA_DIR, "postings.json")
PER_PAGE = 10      # JSearch gives up to 10 postings per page
MAX_PAGE = 50      # JSearch allows pages 1 to 50


# ---------------------------------------------------------------------------
# Reading the command line
# ---------------------------------------------------------------------------
def stop_with_error(message):
    print("ERROR: " + message, flush=True)
    comm.Abort(1)   # also stops all the workers


def read_options():
    args = sys.argv[1:]
    options = {"replay": False, "live": True, "batch": 5, "t1": [],
               "stage2": None, "title": "", "country": "", "count": 0}
    plain = []   # arguments that are not options (title, country, count)

    i = 0
    while i < len(args):
        arg = args[i]
        if arg == "--replay":
            options["replay"] = True
        elif arg == "--live":
            options["live"] = True       # on by default anyway
        elif arg == "--quiet":
            options["live"] = False
        elif arg == "--batch":
            options["batch"] = int(args[i + 1])
            i = i + 1
        elif arg == "--stage2":
            options["stage2"] = args[i + 1]
            i = i + 1
        elif arg == "--t1":
            # read every number after --t1
            while i + 1 < len(args) and not args[i + 1].startswith("--"):
                options["t1"].append(float(args[i + 1]))
                i = i + 1
        else:
            plain.append(arg)
        i = i + 1

    if options["stage2"] is None:
        if len(plain) < 3:
            stop_with_error('usage: coordinator.py "Job Title" country count [options]')
        options["title"] = plain[0]
        options["country"] = plain[1].lower()
        options["count"] = int(plain[2])
    return options


# ---------------------------------------------------------------------------
# Printing helpers
# ---------------------------------------------------------------------------
def bar(share, width):
    """Text bar, for example share 0.6 -> ████████████░░░░░░░░"""
    filled = int(round(share * width))
    return "█" * filled + "░" * (width - filled)


def setting_text(ranks, threads):
    if len(ranks) == 0:
        return "-"
    return str(len(ranks)) + " x " + str(threads)


def draw_screen(now):
    """Live screen. Only rank 0 draws, using information it already has."""
    lines = []
    lines.append("Job Tech Analyzer - " + title + " (" + country + "), "
                 + str(count) + " postings        Elapsed: "
                 + "%.1f" % (now - t0) + " s")
    lines.append("Stage 1: " + setting_text(fetchers, T1)
                 + "    Stage 2: " + setting_text(analyzers, T2))
    lines.append("")

    if len(fetchers) > 0:
        total_pages = pages_done + len(pages_left) + busy_pages
        share = 0.0
        if total_pages > 0:
            share = pages_done / total_pages
        lines.append("Stage 1  pages     " + bar(share, 20) + "  "
                     + str(pages_done) + " / " + str(total_pages)
                     + "   (unique postings: " + str(len(postings)) + ")")
    if len(analyzers) > 0:
        target = count
        if len(postings) > 0 and stage1_done:
            target = len(postings)
        share = 0.0
        if target > 0:
            share = analyzed / target
        lines.append("Stage 2  postings  " + bar(share, 20) + "  "
                     + str(analyzed) + " / " + str(target))
    lines.append("")

    lines.append("Workers")
    for r in fetchers + analyzers:
        unit = "pages"
        if role_of[r] == "analyzer":
            unit = "postings"
        lines.append("  rank %-3d %-9s %-22s done: %d %s"
                     % (r, role_of[r], doing[r], done_items[r], unit))
    lines.append("")

    if len(analyzers) > 0:
        lines.append("Top skills (share of postings analyzed so far)")
        ranking = make_ranking()
        for place in range(10):
            # always 10 rows, so the screen keeps the same height
            if place < len(ranking) and analyzed > 0:
                item = ranking[place]
                share = item[0] / analyzed
                lines.append("  %-16s %s %3d%%  (%d)"
                             % (item[1], bar(share, 20), round(share * 100), item[0]))
            else:
                lines.append("")

    # Full-screen mode (like htop): nothing scrolls, so we just go to the
    # top-left corner (\033[H) and write each line over the old one
    # (\033[K clears the rest of the line). The display stays still.
    # Cut the bottom lines if the window is too short to show them all.
    if len(lines) > screen_rows:
        lines = lines[:screen_rows]

    text = "\033[H"
    for line in lines:
        text = text + line + "\033[K\n"
    text = text + "\033[J"          # clear anything below the display
    screen.write(text)
    screen.flush()


screen_rows = 22  # how many lines fit in the terminal (set when the run starts)


def make_ranking():
    """List of [count, skill], most common first."""
    ranking = []
    for skill in skill_counts:
        ranking.append([skill_counts[skill], skill])
    ranking.sort(reverse=True)
    return ranking


def performance_row(name, setting, seconds, t1, workers):
    """One row of the table: speedup = T1 / Tp, efficiency = speedup / p."""
    if t1 is None:
        if workers == 1:
            speedup_text = "1.00"
            efficiency_text = "100%"
        else:
            speedup_text = "n/a"      # no baseline given with --t1
            efficiency_text = "n/a"
    else:
        speedup = t1 / seconds
        efficiency = speedup / workers
        speedup_text = "%.2f" % speedup
        efficiency_text = "%.0f%%" % (efficiency * 100)
    print("%-22s %-14s %10.3f %10s %12s"
          % (name, setting, seconds, speedup_text, efficiency_text), flush=True)


# ---------------------------------------------------------------------------
# 1. Read the options and meet the workers
# ---------------------------------------------------------------------------
options = read_options()
replay = options["replay"]
live = options["live"]
batch_size = options["batch"]
title = options["title"]
country = options["country"]
count = options["count"]

# Every worker sends a hello message: its rank, role and number of threads
role_of = {}
threads_of = {}
for i in range(size - 1):
    msg = comm.recv(source=MPI.ANY_SOURCE)
    role_of[msg["rank"]] = msg["role"]
    threads_of[msg["rank"]] = msg["threads"]

fetchers = []
analyzers = []
for r in sorted(role_of):
    if role_of[r] == "fetcher":
        fetchers.append(r)
    else:
        analyzers.append(r)

# Which test is this?
if options["stage2"] is not None:
    mode = "stage2"
    if len(analyzers) == 0:
        stop_with_error("--stage2 needs analyzer.py workers")
    fetchers = []   # fetchers (if any) get no work in a stage 2 test
elif len(analyzers) == 0:
    mode = "stage1"
    if len(fetchers) == 0:
        stop_with_error("start fetcher.py workers")
else:
    mode = "pipeline"
    if len(fetchers) == 0:
        stop_with_error("the full pipeline needs fetcher.py workers")

T1 = 0
T2 = 0
if len(fetchers) > 0:
    T1 = threads_of[fetchers[0]]
if len(analyzers) > 0:
    T2 = threads_of[analyzers[0]]
p1 = len(fetchers) * T1     # workers in stage 1
p2 = len(analyzers) * T2    # workers in stage 2

# Warn when there are more processes and threads than cores
used = 1 + p1 + p2
cores = os.cpu_count()
warning = ""
if cores is not None and used > cores:
    warning = ("WARNING: " + str(used) + " processes and threads on "
               + str(cores) + " cores (oversubscribed)")

# ---------------------------------------------------------------------------
# 2. Prepare the data
# ---------------------------------------------------------------------------
postings = []     # unique postings (found in stage 1, or loaded for stage 2)
queue = []        # postings waiting to be sent to an analyzer

if mode == "stage2":
    if not os.path.exists(options["stage2"]):
        stop_with_error("file not found: " + options["stage2"])
    with open(options["stage2"], "r", encoding="utf-8") as f:
        saved = json.load(f)
    title = saved["title"]
    country = saved["country"]
    postings = saved["postings"]
    count = len(postings)
    for job in postings:
        queue.append(job)
elif replay:
    if not os.path.exists(INFO_FILE):
        stop_with_error("no saved pages. Do a live run first.")
    with open(INFO_FILE, "r", encoding="utf-8") as f:
        info = json.load(f)
    if info["title"] != title or info["country"] != country:
        stop_with_error("saved pages are for '" + info["title"] + "' (" + info["country"]
                        + "), not '" + title + "' (" + country + ")")
else:
    # Live run: remove the old saved pages and remember this search
    os.makedirs(PAGES_DIR, exist_ok=True)
    for name in os.listdir(PAGES_DIR):
        if name.startswith("page_") and name.endswith(".json"):
            os.remove(os.path.join(PAGES_DIR, name))
    with open(INFO_FILE, "w", encoding="utf-8") as f:
        json.dump({"title": title, "country": country}, f)

# ---------------------------------------------------------------------------
# 3. Work state
# ---------------------------------------------------------------------------
pages_needed = (count + PER_PAGE - 1) // PER_PAGE    # round up
pages_left = []
if len(fetchers) > 0:
    for page in range(1, pages_needed + 1):
        pages_left.append(page)
next_page = pages_needed + 1
more_results = True   # becomes False when a page comes back empty
pages_done = 0
busy_pages = 0        # pages being fetched right now

seen_ids = set()      # for removing duplicates
seen_keys = set()

skill_counts = {}     # skill -> number of postings that ask for it
analyzed = 0          # postings analyzed so far
sent = 0              # postings sent to analyzers so far
errors = []

idle_fetchers = list(fetchers)
idle_analyzers = list(analyzers)
busy_fetchers = 0
busy_analyzers = 0

doing = {}            # rank -> what it is doing (for the live screen)
done_items = {}       # rank -> pages or postings it has finished
for r in fetchers + analyzers:
    doing[r] = "waiting"
    done_items[r] = 0

stage1_done = (len(fetchers) == 0)
stage1_end = None
stage2_start = None

# ---------------------------------------------------------------------------
# 4. Start together, then hand out work until everything is done
# ---------------------------------------------------------------------------
comm.Barrier()
t0 = MPI.Wtime()
last_draw = 0.0
if live:
    # Write the live screen straight to the terminal, not through mpiexec.
    # mpiexec passes output on in pieces, which breaks updating the same
    # lines. The terminal is "/dev/tty" on Linux/Mac and "CONOUT$" on Windows.
    # If neither can be opened, use normal output instead.
    if os.name == "nt":
        os.system("")          # lets the Windows console understand ANSI codes
        terminal_name = "CONOUT$"
    else:
        terminal_name = "/dev/tty"
    try:
        screen = open(terminal_name, "w", encoding="utf-8")
    except OSError:
        screen = sys.stdout
    # How many lines fit in the terminal window (keep 1 line free)
    try:
        screen_rows = os.get_terminal_size(screen.fileno()).lines - 1
    except OSError:
        screen_rows = 22
    if screen_rows < 5:
        screen_rows = 5
    screen.write("\033[?1049h")              # switch to full-screen mode
    screen.write("\033[?25l")                # hide the blinking cursor
    screen.write("\033[2J")                  # start with an empty screen
    screen.flush()
    draw_screen(t0)                          # first drawing of the screen
    last_draw = time.time()

while True:
    # a) Give pages to free fetchers (each gets up to T1 pages, one per thread)
    while len(idle_fetchers) > 0 and len(pages_left) > 0:
        r = idle_fetchers.pop(0)
        give = pages_left[:threads_of[r]]
        pages_left = pages_left[threads_of[r]:]
        comm.send({"type": "pages", "pages": give, "title": title,
                   "country": country, "replay": replay}, dest=r)
        busy_fetchers = busy_fetchers + 1
        busy_pages = busy_pages + len(give)
        page_names = []
        for page in give:
            page_names.append(str(page))
        doing[r] = "page " + ", ".join(page_names)

    # b) Stage 1 finished? Or do we need more pages because of duplicates?
    if not stage1_done and len(pages_left) == 0 and busy_fetchers == 0:
        if len(postings) < count and more_results and next_page <= MAX_PAGE:
            pages_left.append(next_page)
            next_page = next_page + 1
            continue
        stage1_done = True
        stage1_end = MPI.Wtime()

    # c) Give batches of postings to free analyzers
    while len(idle_analyzers) > 0 and len(queue) > 0 and (len(queue) >= batch_size or stage1_done):
        r = idle_analyzers.pop(0)
        batch = queue[:batch_size]
        queue = queue[batch_size:]
        texts = []
        for job in batch:
            texts.append(job["text"])
        if stage2_start is None:
            stage2_start = MPI.Wtime()
        comm.send({"type": "batch", "texts": texts}, dest=r)
        busy_analyzers = busy_analyzers + 1
        doing[r] = "postings " + str(sent + 1) + "-" + str(sent + len(batch))
        sent = sent + len(batch)

    # d) Everything finished?
    if stage1_done and busy_analyzers == 0:
        if len(analyzers) == 0 or len(queue) == 0:
            break

    # e) Wait for the next message from any worker
    if live:
        # keep the screen moving while we wait
        while not comm.Iprobe(source=MPI.ANY_SOURCE):
            if time.time() - last_draw > 0.25:
                draw_screen(MPI.Wtime())
                last_draw = time.time()
            time.sleep(0.001)   # very short, so workers get their next task fast
    msg = comm.recv(source=MPI.ANY_SOURCE)
    r = msg["rank"]

    if msg["type"] == "pages_done":
        busy_fetchers = busy_fetchers - 1
        busy_pages = busy_pages - len(msg["pages"])
        idle_fetchers.append(r)
        doing[r] = "waiting"
        done_items[r] = done_items[r] + len(msg["pages"])
        pages_done = pages_done + len(msg["pages"])
        for error in msg["errors"]:
            errors.append("rank " + str(r) + ", " + error)
        if msg["empty_pages"] > 0:
            more_results = False      # no more results after an empty page

        # Remove duplicates: same job id, or same title and company
        new_found = 0
        for job in msg["jobs"]:
            if len(postings) >= count:
                break
            if job["id"] != "" and job["id"] in seen_ids:
                continue
            key = job["title"].lower() + "|" + job["company"].lower()
            if key in seen_keys:
                continue
            seen_ids.add(job["id"])
            seen_keys.add(key)
            postings.append(job)
            queue.append(job)
            new_found = new_found + 1

        if len(postings) >= count:
            pages_left = []           # we have enough, stop handing out pages

        # If these pages gave nothing new, the search has run out of new jobs
        # (JSearch repeats old ones). Stop asking for extra pages, to save credits.
        if new_found == 0 and len(msg["jobs"]) > 0:
            more_results = False

    elif msg["type"] == "batch_done":
        busy_analyzers = busy_analyzers - 1
        idle_analyzers.append(r)
        doing[r] = "waiting"
        done_items[r] = done_items[r] + msg["number"]
        analyzed = analyzed + msg["number"]
        for skill in msg["counts"]:
            skill_counts[skill] = skill_counts.get(skill, 0) + msg["counts"][skill]

t_end = MPI.Wtime()

# Tell every worker to stop
for r in role_of:
    comm.send({"type": "stop"}, dest=r)

# Save the postings after a live run, for stage 2 tests
if len(fetchers) > 0 and not replay:
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(POSTINGS_FILE, "w", encoding="utf-8") as f:
        json.dump({"title": title, "country": country, "postings": postings}, f)

# ---------------------------------------------------------------------------
# 5. Print the results
# ---------------------------------------------------------------------------
if live:
    draw_screen(t_end)                    # last update, showing 100%
    time.sleep(2)                         # keep the finished screen for 2 s
    screen.write("\033[?25h")             # show the cursor again
    screen.write("\033[?1049l")           # leave full-screen mode
    screen.flush()

print("", flush=True)
print("Job Tech Analyzer - " + title + " (" + country + ")", flush=True)

if len(fetchers) > 0:
    print("Unique postings collected: " + str(len(postings)) + " of " + str(count)
          + " asked, from " + str(pages_done) + " pages", flush=True)
    if not replay:
        print("Saved to " + POSTINGS_FILE + " and " + PAGES_DIR, flush=True)

if analyzed > 0:
    print("", flush=True)
    print("Skill ranking (" + str(analyzed) + " postings)", flush=True)
    ranking = make_ranking()
    place = 1
    for item in ranking:
        share = item[0] / analyzed
        print("%3d. %-18s %s %5.1f%%  (%d)"
              % (place, item[1], bar(share, 20), share * 100, item[0]), flush=True)
        place = place + 1

# Performance table
t1_values = options["t1"]
print("", flush=True)
print("%-22s %-14s %10s %10s %12s" % ("Stage", "R x T", "Time (s)", "Speedup", "Efficiency"),
      flush=True)

if mode == "stage1":
    base = None
    if len(t1_values) >= 1:
        base = t1_values[0]
    performance_row("Stage 1 (fetcher.py)", setting_text(fetchers, T1),
                    t_end - t0, base, p1)
elif mode == "stage2":
    base = None
    if len(t1_values) >= 1:
        base = t1_values[0]
    performance_row("Stage 2 (analyzer.py)", setting_text(analyzers, T2),
                    t_end - t0, base, p2)
else:
    base1 = None
    base2 = None
    base_all = None
    if len(t1_values) >= 3:
        base1 = t1_values[0]
        base2 = t1_values[1]
        base_all = t1_values[2]
    stage2_seconds = 0.0
    if stage2_start is not None:
        stage2_seconds = t_end - stage2_start
    performance_row("Stage 1 (fetcher.py)", setting_text(fetchers, T1),
                    stage1_end - t0, base1, p1)
    performance_row("Stage 2 (analyzer.py)", setting_text(analyzers, T2),
                    stage2_seconds, base2, p2)
    # The overall baseline (1x1 + 1x1) already uses 2 workers, so the
    # overall efficiency compares with 2 workers: speedup / ((p1 + p2) / 2)
    performance_row("Overall", setting_text(fetchers, T1) + " + " + setting_text(analyzers, T2),
                    t_end - t0, base_all, (p1 + p2) / 2)
    print("(The stages overlap, so stage 1 + stage 2 is more than overall.)", flush=True)
    print("(Overall efficiency = speedup / ((p1 + p2) / 2), because the 1x1 + 1x1"
          " baseline already uses 2 workers.)", flush=True)

if warning != "":
    print("", flush=True)
    print(warning, flush=True)

if len(errors) > 0:
    print("", flush=True)
    print("Errors:", flush=True)
    for error in errors:
        print("  " + error, flush=True)