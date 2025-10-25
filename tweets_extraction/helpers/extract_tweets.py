import tweepy
import pandas as pd
import json
import boto3
from io import StringIO

def fetch_tweets():
    bearer_token = "AAAAAAAAAAAAAAAAAAAAAAgV5AEAAAAAKFQDFN7Y5iIDgpiruY8AAN%2B2xc8%3DlNk2AgcnIZWzxwZQ4hLgam4NHmOvqLpPw1FkguxoOAupbE0hlz"

    #initialize client
    client = tweepy.Client(bearer_token = bearer_token)

    #get user info
    username = "elonmusk"
    user = client.get_user(username = username)

    #fetch latest 5 tweets

    tweets = client.get_users_tweets(
        id = user.data.id,
        max_results = 5,
        tweet_fields = ["created_at", "public_metrics"]
    )

    tweets_list = []

    for tweet in tweets.data:
        metrics = tweet.public_metrics
        tweets_list.append({
            "text": tweet.text,
            "created_at": tweet.created_at,
            "reply_count": metrics['reply_count'],
            "retweet_count": metrics['retweet_count']
        })

    #convert to dataframe
    tweets_df = pd.DataFrame(tweets_list)
    print(tweets_df)

    bucket = 'airflow-demo-bkt'
    key = 'tweets_5.csv'

    s3 = boto3.client('s3')

    csv_buffer = StringIO()
    tweets_df.to_csv(csv_buffer, index = False)
    s3.put_object(Bucket = bucket, Key = key, Body = csv_buffer.getvalue())
    print("CSV file uploaded to S3 successfully")
    

