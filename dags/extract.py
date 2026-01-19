import requests
import os
import pandas as pd
import time 
def extract_reddit_data(subreddit="python", limit=25, time_filter="day"):
    """Extract data from Reddit API"""
    
    # Get credentials from environment variables (not Airflow Variables)
    client_id = os.environ.get("REDDIT_CLIENT_ID")
    client_secret = os.environ.get("REDDIT_CLIENT_SECRET") 
    user_agent = os.environ.get("REDDIT_USER_AGENT", "airflow-reddit-etl/1.0")
    
    if not client_id or not client_secret:
        raise ValueError("Reddit API credentials not found in environment variables")
    
    print(f"Using client_id: {client_id[:8]}...")  # Log partial ID for debugging
    
    # Reddit OAuth2 authentication
    auth = requests.auth.HTTPBasicAuth(client_id, client_secret)
    data = {'grant_type': 'client_credentials'}
    headers = {'User-Agent': user_agent}
    
    # Get access token
    token_response = requests.post('https://www.reddit.com/api/v1/access_token',
                                  auth=auth, data=data, headers=headers)
    token_response.raise_for_status()
    token = token_response.json()['access_token']
    
    # Make API request
    headers['Authorization'] = f'bearer {token}'
    url = f'https://oauth.reddit.com/r/{subreddit}/top'
    params = {'limit': limit, 't': time_filter}
    
    response = requests.get(url, headers=headers, params=params)
    response.raise_for_status()
    
    return response.json()


def extract_reddit_comments(ti, subreddit="python", limit_per_post=50, sleep_sec=0.3):
    """Extract top comments for Reddit posts"""
    
    # Get credentials
    client_id = os.environ.get("REDDIT_CLIENT_ID")
    client_secret = os.environ.get("REDDIT_CLIENT_SECRET")
    user_agent = os.environ.get("REDDIT_USER_AGENT", "airflow-reddit-etl/1.0")
    
    if not client_id or not client_secret:
        raise ValueError("Reddit API credentials not found in environment variables")
    
    # Authenticate
    auth = requests.auth.HTTPBasicAuth(client_id, client_secret)
    data = {'grant_type': 'client_credentials'}
    headers = {'User-Agent': user_agent}
    
    token_response = requests.post('https://www.reddit.com/api/v1/access_token',
                                  auth=auth, data=data, headers=headers)
    token_response.raise_for_status()
    token = token_response.json()['access_token']
    headers['Authorization'] = f'bearer {token}'
    

    # Prefer post_ids from transform to keep consistency with inserted posts
    payload = ti.xcom_pull(task_ids="transform_reddit_data") or {}
    posts = payload.get("posts", []) or []
    post_ids = [p.get("post_id") for p in posts if p.get("post_id")]

    # Fallback: fetch current top posts if none were found in XCom
    if not post_ids:
        url = f'https://oauth.reddit.com/r/{subreddit}/top'
        resp = requests.get(url, headers=headers, params={'limit': 10, 't': 'day'})
        resp.raise_for_status()
        posts_json = resp.json()
        post_ids = [child.get("data", {}).get("id")
                    for child in posts_json.get("data", {}).get("children", [])
                    if child.get("data", {}).get("id")]
    comments_all = []
    
    # Fetch comments for each post
    for child in posts_json["data"].get("children", []):
        post_data = child.get("data", {})
        post_id = post_data.get("id")
        
        comments_url = f"https://oauth.reddit.com/comments/{post_id}"
        params = {"limit": limit_per_post, "sort": "top"}
        
        try:
            comments_response = requests.get(comments_url, headers=headers, params=params)
            comments_response.raise_for_status()
            comments_json = comments_response.json()
            
            # comments_json is a list: [post_listing, comments_listing]
            if isinstance(comments_json, list) and len(comments_json) > 1:
                comments_listing = comments_json[1]
                
                for child_comment in comments_listing.get("data", {}).get("children", []):
                    if child_comment.get("kind") != "t1":
                        continue
                    
                    comment_data = child_comment.get("data", {})
                    comments_all.append({
                        "comment_id": comment_data.get("id"),
                        "post_id": post_id,
                        "parent_id": comment_data.get("parent_id"),
                        "author": comment_data.get("author"),
                        "body": comment_data.get("body"),
                        "score": comment_data.get("score"),
                        "created_utc": comment_data.get("created_utc"),
                    })
        except Exception as e:
            print(f"Error fetching comments for post {post_id}: {e}")
        
        # Be respectful to Reddit API
        time.sleep(sleep_sec)
    
    return comments_all
