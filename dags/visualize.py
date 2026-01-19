import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
import airflow.hooks.postgres_hook as pg


def visualize_reddit_data():
    hook = pg.PostgresHook(postgres_conn_id="postgres_visual")
    conn = hook.get_conn()
    cur = conn.cursor()

    # Top posts by score
    cur.execute("""
                SELECT r.title, pm.score 
                FROM reddit_posts r 
                join post_metrics pm on r.post_id = pm.post_id 
                ORDER BY score DESC LIMIT 10""")
    df_top = pd.DataFrame(cur.fetchall(), columns=["title", "score"])
    plt.figure(figsize=(12, 6))
    sns.barplot(x="score", y="title", data=df_top, orient="h")
    plt.title("Top 10 Reddit Posts by Score")
    plt.tight_layout()
    plt.savefig("/opt/airflow/logs/reddit_top_posts.png", dpi=200)
    plt.close()


    # Posting time distribution by hours
    cur.execute( """
        SELECT date_part('hour', r.created_at) AS hour, COUNT(*) AS post_count
        FROM reddit_posts r 
        GROUP BY 1
        ORDER BY 1  
        """)
    df_hours = pd.DataFrame(cur.fetchall(), columns=["hour", "post_count"])
    plt.figure(figsize=(10, 6))
    sns.barplot(x="hour", y="post_count", data=df_hours, color="#4C72B0")
    plt.title("Posts by Hour of Day")
    plt.xlabel("Hour (0–23)")
    plt.ylabel("Number of Posts")
    plt.tight_layout()
    plt.savefig("/opt/airflow/logs/reddit_posts_by_hour.png", dpi=200)
    plt.close()

    # Comment depth (comments per post)
    cur.execute("""
        SELECT r.title, COALESCE(pm.num_comments, 0) AS comment_count
        FROM reddit_posts r
        JOIN post_metrics pm ON r.post_id = pm.post_id
    """)
    df_comments = pd.DataFrame(cur.fetchall(), columns=["title", "comment_count"])


    # Boxplot for overall depth distribution
    plt.figure(figsize=(6, 6))
    sns.boxplot(y="comment_count", data=df_comments, color="#55A868")
    plt.title("Comment Depth per Post (Distribution)")
    plt.ylabel("Comments per Post")
    plt.tight_layout()
    plt.savefig("/opt/airflow/logs/reddit_comment_depth_box.png", dpi=200)
    plt.close()

    # # Daily average score trend (from metrics snapshots)
    # cur.execute("""
    #     SELECT date_trunc('day', collected_at) AS day, AVG(score) AS avg_score
    #     FROM post_metrics
    #     GROUP BY 1
    #     ORDER BY 1
    # """)
    # df_trend = pd.DataFrame(cur.fetchall(), columns=["day", "avg_score"])
    # plt.figure(figsize=(12, 6))
    # sns.lineplot(x="day", y="avg_score", data=df_trend, marker="o")
    # plt.title("Average Post Score Trend (Daily)")
    # plt.tight_layout()
    # plt.savefig("/opt/airflow/logs/reddit_score_trend.png", dpi=200)
    # plt.close()

    cur.close()
    conn.close()
    return "Saved charts to /opt/airflow/logs"
