from airflow.models import Variable
from datetime import datetime, timezone

def transform_reddit_data(ti, subreddit: str = "python"):
    raw_json = ti.xcom_pull(task_ids="extract_reddit_data")
    if not raw_json or "data" not in raw_json:
        return {"posts": [], "metrics": []}

    # Incremental cutoff by subreddit
    var_key = f"REDDIT_LAST_RUN_{subreddit.lower()}"
    try:
        last_run = float(Variable.get(var_key))
    except Exception:
        last_run = 0.0

    posts = []
    metrics = []
    now_ts = datetime.now(tz=timezone.utc)

    for child in raw_json["data"].get("children", []):
        d = child.get("data", {})
        created_utc = d.get("created_utc")
        if created_utc is None or created_utc <= last_run:
            continue

        posts.append({
            "subreddit": d.get("subreddit"),
            "post_id": d.get("id"),
            "title": d.get("title"),
            "author": d.get("author"),
            "created_utc": created_utc,
            "url": d.get("url"),
            "is_self": d.get("is_self"),
            "over_18": d.get("over_18"),
        })
        metrics.append({
            "post_id": d.get("id"),
            "score": d.get("score"),
            "num_comments": d.get("num_comments"),
            "upvote_ratio": d.get("upvote_ratio"),
            "collected_at": now_ts.isoformat(),
        })

    return {"posts": posts, "metrics": metrics}