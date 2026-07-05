import time
import pandas as pd
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from diskcache import Cache

CACHE_PATH = "/Users/kaushikkumar/GitHub/netflix_movies/src/data_ingestion"
NETFLIX_MOVIES_DATA = "/Users/kaushikkumar/GitHub/netflix_movies/data/netflix_movies.csv"
NETFLIX_RATINGS_DATA = "/Users/kaushikkumar/GitHub/netflix_movies/data/netflix_ratings.csv"


API_KEY = "29250831" 
BASE_URL = 'http://www.omdbapi.com'
MAX_WORKERS = 20

DAILY_LIMIT = 1000
SECONDS_IN_A_DAY = 86400

cache = Cache(CACHE_PATH)

def read_data(df_path) -> pd.DataFrame:
    df = pd.read_csv(df_path)
    ratings = df[['imdb_id']].copy()
    ratings['rotten_tomatoes_rating'] = None
    ratings['metacritic_rating'] = None
    ratings['imdb_rating'] = None
    return ratings

def save_data(df: pd.DataFrame) -> None:
    df.to_csv(NETFLIX_RATINGS_DATA, index=False)

def extract_ratings(index, ratings_data):
    rotten_tomatoes_rating = None
    metacritic_rating = None
    imdb_rating = None

    if 'Ratings' in ratings_data:
        for rating in ratings_data['Ratings']:
            source = rating.get('Source')
            value = rating.get('Value')
            if source == 'Rotten Tomatoes':
                rotten_tomatoes_rating = value
            elif source == 'Metacritic':
                metacritic_rating = value
            elif source == 'Internet Movie Database':
                imdb_rating = value
                
    if not imdb_rating and 'imdbRating' in ratings_data:
        imdb_rating = ratings_data['imdbRating']

    return index, {
        'rotten_tomatoes_rating': rotten_tomatoes_rating,
        'metacritic_rating': metacritic_rating,
        'imdb_rating': imdb_rating
    }

def fetch_ratings(row_data):
    index, row = row_data
    imdb_id = str(row['imdb_id']).strip()
    
    if not imdb_id or pd.isna(row['imdb_id']):
        return index, None

    cache_key = f"ratings_{imdb_id}"
    if cache_key in cache:
        cached_value = cache[cache_key]
        return index, (None if cached_value == "NOT_FOUND" else cached_value)

    payload = {"i": imdb_id, "apikey": API_KEY}
    try:
        response = requests.get(BASE_URL, params=payload, timeout=5)
        if response.status_code == 200:
            ratings_data = response.json()
            if ratings_data.get("Response") == "True":
                idx, parsed_ratings = extract_ratings(index, ratings_data)
                return idx, parsed_ratings
    except requests.RequestException:
        pass

    return index, None

def run_pipeline():
    print("Loading data .....")
    data = read_data(NETFLIX_MOVIES_DATA)   
    print("Syncing cache from local cache file ...工程...")
    cached_count = 0
    not_found_count = 0
    
    for index, row in data.iterrows():
        imdb_id = str(row['imdb_id']).strip() if not pd.isna(row['imdb_id']) else None
        if not imdb_id:
            continue
            
        cache_key = f"ratings_{imdb_id}"
        if cache_key in cache:
            cached_value = cache[cache_key]
            if cached_value == "NOT_FOUND":
                not_found_count += 1
            elif isinstance(cached_value, dict):
                cached_count += 1
                data.at[index, 'rotten_tomatoes_rating'] = cached_value.get('rotten_tomatoes_rating')
                data.at[index, 'metacritic_rating'] = cached_value.get('metacritic_rating')
                data.at[index, 'imdb_rating'] = cached_value.get('imdb_rating')

    print(f"Cache sync complete! Synced {cached_count} items from cache. Found {not_found_count} skips.")

    remaining_rows = []
    for index, row in data.iterrows():
        has_imdb = pd.notna(row['imdb_id']) and str(row['imdb_id']).strip() != ""
        missing_ratings = pd.isna(row['imdb_rating']) and pd.isna(row['rotten_tomatoes_rating'])
        
        if has_imdb and missing_ratings:
            cache_key = f"ratings_{str(row['imdb_id']).strip()}"
            if cache.get(cache_key) != "NOT_FOUND":
                remaining_rows.append((index, row))

    print(f"Dataset Summary -> Total Items: {len(data)} | To Network Fetch: {len(remaining_rows)}")

    if not remaining_rows:
        print("Complete! All entries are fully updated and saved.")
        save_data(data)
        return
    
    while remaining_rows:
        current_batch = remaining_rows[:DAILY_LIMIT]
        remaining_rows = remaining_rows[DAILY_LIMIT:]
        
        batch_start_time = time.time()
        print(f"\nFetching safe quota batch of {len(current_batch)} items...")

        results = {}
        success_count = 0
        
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(fetch_ratings, row): row for row in current_batch}
            
            for future in tqdm(as_completed(futures), total=len(futures), desc="Fetching from OMDb"):
                index, ratings = future.result()
                results[index] = ratings
                
                row_info = data.loc[index]
                cache_key = f"ratings_{str(row_info['imdb_id']).strip()}"
                
                if ratings:
                    success_count += 1
                    cache[cache_key] = ratings
                else:
                    cache[cache_key] = "NOT_FOUND"

        print(f"Batch Processing complete. Found {success_count} new movie sets out of {len(current_batch)} attempts.")

        for idx, value in results.items():
            if value:
                data.at[idx, 'imdb_rating'] = value['imdb_rating']
                data.at[idx, 'rotten_tomatoes_rating'] = value['rotten_tomatoes_rating']
                data.at[idx, 'metacritic_rating'] = value['metacritic_rating']
                
        print("Saving current progress to CSV file ......")
        save_data(data)
        print(f"Progress successfully saved. Remaining items in master queue: {len(remaining_rows)}")
        
        if remaining_rows:
            elapsed = time.time() - batch_start_time
            sleep_needed = max(0, SECONDS_IN_A_DAY - elapsed)
            resume_time = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(time.time() + sleep_needed))
            
            print(f"Daily allotment threshold reached. Sleeping for {sleep_needed / 3600:.2f} hours...")
            print(f"Pipeline will automatically resume at: {resume_time}")
            time.sleep(sleep_needed)

if __name__ == "__main__":
    run_pipeline()
