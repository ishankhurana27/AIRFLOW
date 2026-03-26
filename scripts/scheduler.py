import json
from datetime import datetime

STATE_FILE = "/opt/airflow/data/scheduler_state.json"
MAX_THREADS = 4


def load_state():
    try:
        with open(STATE_FILE, "r") as f:
            return json.load(f)
    except:
        return {"queue": [], "running": [], "completed": []}


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


def estimate_threads(job):
    return {
        "light": 1,
        "medium": 2,
        "heavy": 3
    }[job["compute"]]


def estimate_duration(job):
    return {
        "light": 1,
        "medium": 2,
        "heavy": 3
    }[job["compute"]]


def run_scheduler(new_jobs):

    state = load_state()

    queue = state["queue"]
    running = state["running"]
    completed = state["completed"]

    now = datetime.now()

    # 🔹 Add new jobs
    queue.extend(new_jobs)

    # 🔹 Update queue jobs
    for job in queue:
        job["wait_time"] = (
            now - datetime.fromisoformat(job["arrival_time"])
        ).seconds
        job["threads"] = estimate_threads(job)

    # 🔹 Process running jobs
    still_running = []

    for job in running:
        job["remaining"] -= 1

        if job["remaining"] <= 0:
            print(f"✅ Completed {job['id']}")
            completed.append(job)
        else:
            still_running.append(job)

    running = still_running

    # 🔹 Available threads
    used = sum(j["threads"] for j in running)
    available = MAX_THREADS - used

    # 🔹 Sort queue (fairness + small jobs)
    queue = sorted(queue, key=lambda x: (-x["wait_time"], x["threads"]))

    new_queue = []

    for job in queue:
        if job["threads"] <= available:

            print(f"▶️ Running {job['id']} ({job['compute']})")

            job["remaining"] = estimate_duration(job)

            running.append(job)
            available -= job["threads"]

        else:
            log(f"⛔ NOT SCHEDULED {job['id']} | needs={job['threads']} | available={available}")
            new_queue.append(job)

    queue = new_queue

    state = {
        "queue": queue,
        "running": running,
        "completed": completed
    }

    save_state(state)

    print(f"⚙️ Running: {len(running)} | Queue: {len(queue)}")

    return state