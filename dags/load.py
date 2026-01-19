import airflow.hooks.postgres_hook as pg
from datetime import datetime, timezone
import pandas as pd
from airflow.models import Variable
import os 
def load_reddit_data(ti):
    payload = ti.xcom_pull(task_ids="transform_reddit_data") or {}
    posts = payload.get("posts", [])
    metrics = payload.get("metrics", [])
    comments = ti.xcom_pull(task_ids="extract_reddit_comments") or []

    # Ensure comments reference posts that will exist (avoid FK violations)
    allowed_post_ids = {p.get("post_id") for p in posts}
    if comments:
        comments = [c for c in comments if c.get("post_id") in allowed_post_ids]
        
    if not posts and not metrics and not comments:
        return "No records to load"
 
    hook = pg.PostgresHook(postgres_conn_id="postgres_default")
    conn = hook.get_conn()
    cur = conn.cursor()

    reset_schema = os.environ.get("REDDIT_RESET_SCHEMA")
    # reset_schema = True
    if reset_schema:
        # Fix: drop the actual tables used by the DAG
        cur.execute("DROP TABLE IF EXISTS reddit_comments;")
        cur.execute("DROP TABLE IF EXISTS post_metrics;")
        cur.execute("DROP TABLE IF EXISTS reddit_posts;")
    # Base posts table (keep existing schema, add columns if missing)
    cur.execute(
        """  
        CREATE TABLE IF NOT EXISTS reddit_posts (
            subreddit TEXT NOT NULL,
            post_id TEXT PRIMARY KEY,
            title TEXT,
            author TEXT,
            created_at TIMESTAMP,
            url TEXT
        );
        """
    )
    cur.execute("ALTER TABLE reddit_posts ADD COLUMN IF NOT EXISTS is_self BOOLEAN;")
    cur.execute("ALTER TABLE reddit_posts ADD COLUMN IF NOT EXISTS over_18 BOOLEAN;")

    # Metrics snapshot table
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS post_metrics (
            post_id TEXT NOT NULL REFERENCES reddit_posts(post_id),
            score INTEGER,
            num_comments INTEGER,
            upvote_ratio FLOAT,
            collected_at TIMESTAMP NOT NULL,
            PRIMARY KEY(post_id, collected_at)
        );
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_post_metrics_post_id ON post_metrics(post_id);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_post_metrics_collected_at ON post_metrics(collected_at);")

    # Comments table
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS reddit_comments (
            comment_id TEXT PRIMARY KEY,
            post_id TEXT NOT NULL REFERENCES reddit_posts(post_id),
            parent_id TEXT,
            author TEXT,
            body TEXT,
            score INTEGER,
            created_at TIMESTAMP
        );
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_reddit_comments_post_id ON reddit_comments(post_id);")

    # Upsert posts
    upsert_posts = """
        INSERT INTO reddit_posts (subreddit, post_id, title, author, created_at, url, is_self, over_18)
        VALUES (%s, %s, %s, %s, to_timestamp(%s), %s, %s, %s)
        ON CONFLICT (post_id) DO UPDATE SET
          title = EXCLUDED.title,
          author = EXCLUDED.author,
          url = EXCLUDED.url,
          is_self = EXCLUDED.is_self,
          over_18 = EXCLUDED.over_18,
          created_at = EXCLUDED.created_at;
    """
    for p in posts:
        cur.execute(
            upsert_posts,
            (
                p["subreddit"],
                p["post_id"],
                p["title"],
                p["author"],
                p["created_utc"],
                p["url"],
                p.get("is_self"),
                p.get("over_18"),
            ),
        )

    # Insert metrics snapshots
    insert_metrics = """
        INSERT INTO post_metrics (post_id, score, num_comments, upvote_ratio, collected_at)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (post_id, collected_at) DO UPDATE SET
            score = EXCLUDED.score,
            num_comments = EXCLUDED.num_comments,
            upvote_ratio = EXCLUDED.upvote_ratio
    """
    for m in metrics:
        cur.execute(
            insert_metrics,
            (
                m["post_id"],
                m["score"],
                m["num_comments"],
                m.get("upvote_ratio"),
                m["collected_at"],
            ),
        )

    # Insert comments
    insert_comments = """
        INSERT INTO reddit_comments (comment_id, post_id, parent_id, author, body, score, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, to_timestamp(%s))
        ON CONFLICT (comment_id) DO NOTHING
    """
    for c in comments:
        if not c.get("comment_id"):
            continue
        cur.execute(
            insert_comments,
            (
                c["comment_id"],
                c["post_id"],
                c.get("parent_id"),
                c.get("author"),
                c.get("body"),
                c.get("score"),
                c.get("created_utc"),
            ),
        )

    # Advance incremental watermark
    if posts:
        sub = posts[0]["subreddit"].lower()
        max_created = max(p["created_utc"] for p in posts if p.get("created_utc"))
        Variable.set(f"REDDIT_LAST_RUN_{sub}", str(max_created))

    conn.commit()
    cur.close()
    conn.close()
    return f"Loaded posts={len(posts)}, metrics={len(metrics)}, comments={len(comments)}"