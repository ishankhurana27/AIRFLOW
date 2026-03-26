from datetime import datetime
from datetime import timedelta
import random

def generate_jobs(batch_name, start_id):
    jobs = []
    for i in range(30):
        jobs.append({
            "id": f"{batch_name}_{start_id + i}",
            "rows": random.choice([500, 2000, 15000]),
            "source": random.choice(["csv", "db"]),
            "arrival_time": (datetime.now() - timedelta(seconds=random.randint(0, 60))).isoformat()
        })
    return jobs


def get_jobs(execution_time):
    hour = execution_time.hour
    minute = execution_time.minute
    
    # 🔥 6:15 IST → 12:45 UTC
    if hour == 14 and minute == 45:
        print("🔥 8:15 PM batch")
        return generate_jobs("8_15 PM", 100)

    if hour == 15 and minute == 0:
        print("🔥 8:30 batch")
        return generate_jobs("8_30PM", 200)

    return []