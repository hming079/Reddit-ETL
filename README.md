# Reddit Data Pipeline (Airflow + PostgreSQL)

## Overview

This project builds an end-to-end data pipeline that extracts data from the Reddit API, transforms it, and loads it into PostgreSQL for analytics and visualization. The pipeline is orchestrated using Apache Airflow and is designed with correctness, incremental loading, and analytics-readiness in mind.

The goal of this project is to demonstrate core data engineering concepts at an intern / junior level rather than large-scale production systems.

---
<img width="1502" height="798" alt="image" src="https://github.com/user-attachments/assets/99e07b1e-6de1-4a24-9657-6097594db03e" />

## Architecture

```
Reddit API
   ↓
Airflow (Extract, Transform, Load)
   ↓
PostgreSQL (Analytics-ready tables)
   ↑
BI Tools (Metabase / Superset / Power BI)
```

### Component Roles

* **Reddit API**: Data source for posts, metrics, and comments
* **Airflow**: Orchestrates ETL tasks, scheduling, retries, and incremental logic
* **PostgreSQL**: Acts as the analytical data store
* **BI Tool**: Connects directly to PostgreSQL for visualization

---

## Data Collected

### Reddit Posts

* subreddit
* post_id
* title
* author
* score
* num_comments
* created_at
* url
* is_self
* over_18

### Post Metrics (Snapshots)

Metrics are stored as time-based snapshots to capture how engagement changes over time.

* post_id
* score
* num_comments
* upvote_ratio
* collected_at

### Reddit Comments

* comment_id
* post_id
* parent_id
* author
* body
* score
* created_at

---

## Database Schema

### reddit_posts

Stores the latest state of each Reddit post.

Primary Key:

* post_id

### post_metrics

Stores historical snapshots of post engagement.

Primary Key:

* (post_id, collected_at)

Indexes:

* post_id
* collected_at

### reddit_comments

Stores comments associated with posts.

Primary Key:

* comment_id

Foreign Key:

* post_id → reddit_posts(post_id)

---

## ETL Design

### Extract

* Data is fetched from the Reddit API using authenticated requests
* Posts, metrics, and comments are extracted separately

### Transform

* Select relevant fields for analytics
* Normalize timestamps
* Prepare metric snapshots

### Load

* Upsert posts to avoid duplicates
* Insert metric snapshots for time-based analysis
* Insert comments with idempotent logic

---

## Incremental Loading

To avoid reprocessing the same data, the pipeline uses an incremental watermark strategy:

* The latest `created_utc` timestamp per subreddit is stored in Airflow Variables
* Each run only processes data newer than the last successful run

This ensures:

* Idempotent loads
* Reduced API calls
* Stable downstream analytics

---

## Orchestration with Airflow

Key Airflow features used:

* Task-based DAG design
* XComs for passing intermediate data
* Retry and failure handling
* Configurable scheduling

Airflow acts as the control plane and does not serve data directly to BI tools.

---

## Analytics & Visualization

PostgreSQL serves as the single source of truth for analytics.

Typical analyses include:

* Top posts by score
* Score vs number of comments
* Score distribution
* Engagement changes within a day
* Comparison of self-posts vs link-posts

BI tools connect directly to PostgreSQL or curated SQL views built on top of raw tables.

---

## Design Decisions

* PostgreSQL is used instead of a cloud data warehouse due to platform and billing constraints
* Metric snapshots are stored to enable time-based analysis
* Schema is designed for analytics rather than transactional workloads

---

## Limitations

* Data currently covers a limited time window (e.g. one day)
* No large-scale distributed processing is implemented
* Cloud data warehouses are not used at this stage

These constraints are intentional to keep the project focused on fundamentals.

---

## Future Improvements

* Extend data collection across multiple days
* Add more subreddits
* Introduce analytical views or marts
* Migrate analytics layer to a cloud data warehouse when available
* Add automated data quality checks

---

## Tech Stack

* Python
* Apache Airflow
* PostgreSQL
* Reddit API
* BI Tool (Metabase / Superset / Power BI)

---

## Author

Built as a personal data engineering learning project.
