def estimate_compute(job):
    # Static logic
    if job["rows"] > 10000:
        base = "heavy"
    elif job["rows"] > 1000:
        base = "medium"
    else:
        base = "light"

    # Metadata logic (source-based)
    if job["source"] == "db" and base != "heavy":
        return "medium"

    return base