from email import header
import time
import pandas as pd
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor,as_completed
import requests
from diskcache import Cache
import re

CACHE_PATH = "/Users/kaushikkumar/GitHub/netflix_movies/src/data_ingestion"
NETFLIX_DATA = "/Users/kaushikkumar/GitHub/netflix_movies/data/netflix_data.csv"
NETFLIX_MOVIES_DATA = "/Users/kaushikkumar/GitHub/netflix_movies/data/netflix_movies.csv"



API_KEY = 29250831
BASE_URL = 'http://www.omdbapi.com'
MAX_WORKERS = 20
HEADERS = {"Authorization": f"Bearer {API_KEY}", "Accept": "application/json"}

DAILY_LIMIT = 1000
SECONDS_IN_A_DAY = 86400

cache = Cache(CACHE_PATH)

def read_data(df_path) -> pd.DataFrame:
    df = pd.read_csv(df_path)
    if 'imdb_id' not in df.columns:
        df['imdb_id'] = None
    return df

def save_data(df: pd.DataFrame) -> None:
    df.to_csv(NETFLIX_MOVIES_DATA, index=False)


def fetch_imdb_id(row_data) -> tuple:
    index, row = row_data
    row['title'] = re.sub(r'\W+', '_', row['title'])
    cache_key = f"{row['title']}_{row['release_year']}"
    cached_value = cache.get(cache_key)
    if cache_key in cache:
        return index, (None if cached_value == "NOT_FOUND" else cached_value)
    payload = {"s": row["title"], "y": row["release_year"], "apikey": API_KEY}

    try:
        response = requests.get(BASE_URL, params=payload, timeout=5)
        if response.status_code == 200:
            json_data = response.json()
            search_results = json_data.get('Search',[])
            if search_results:
                return index, search_results[0].get("imdbID", None)
    except requests.RequestException:
        pass

    return index, None



def run_pipeline():
    print("Loading data .....")
    data = read_data(NETFLIX_DATA)
    print("Syncing cache from local cache file ......")
    cached_count=0
    not_found_count=0
    for index, row in data.iterrows():
        row['title'] = re.sub(r'\W+', '_', row['title'])
        cache_key = f"{row['title']}_{row['release_year']}"
        if cache_key in cache:
            cached_value = cache.get(cache_key)
            if cached_value == "NOT_FOUND":
                cached_value = None
                not_found_count+=1
            elif cached_value is not None:
                cached_value = str(cached_value)
                cached_count+=1
            data.at[index, 'imdb_id'] = cached_value

        print(f"Cache sync complete! Found {cached_count} IDs and {not_found_count} skipped ('NOT_FOUND') items locally.")

    row_tuples = list(data.iterrows())
    remaining_rows = [r for r in row_tuples if pd.isna(data.at[r[0], 'imdb_id']) or data.at[r[0], 'imdb_id'] is None]

    print(f" Dataset Summary -> Total: {len(data)} | Already Resolved: {cached_count + not_found_count} | To Fetch: {len(remaining_rows)}")

    if not remaining_rows:
        print("Complete! All entries are fully updated and saved.")
        return
    
    while remaining_rows:
        current_batch = remaining_rows[:DAILY_LIMIT]
        remaining_rows = remaining_rows[DAILY_LIMIT:]
        
        batch_start_time = time.time()
        print(f"\n Fetching safe quota batch of {len(current_batch)} items...")

        results = {}
        success_count=0
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [executor.submit(fetch_imdb_id, row) for row in current_batch]
            for future in tqdm(as_completed(futures), total=len(futures), desc="Fetching from OMDb"):
                index, imdb_id = future.result()
                results[index] = imdb_id
                if imdb_id:
                    success_count+=1
                row_info = data.loc[index]
                cache_key = f"{row_info['title']}_{row_info['release_year']}"
                cache[cache_key] = imdb_id if imdb_id else "NOT_FOUND"
        print(f"Bactch Processing complete. Found {success_count} new IMDb IDs out of {len(current_batch)} attempts.")

        for idx, value in results.items():
            data.at[idx, 'imdb_id'] = value
        print("Saving current progress to CSV file ......")
        save_data(data)
        print(f"Progress successfully saved to CSV file. Remaining items in master queue: {len(remaining_rows)}")
        if remaining_rows:
            elapsed = time.time() - batch_start_time
            sleep_needed = max(0, SECONDS_IN_A_DAY - elapsed)
            
            resume_epoch = time.time() + sleep_needed
            resume_time = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(resume_epoch))
            
            print("Daily allotment threshold reached.")
            print(f"Sleeping for {sleep_needed / 3600:.2f} hours to avoid overages...")
            print(f"Pipeline will automatically wake up and resume at: {resume_time}")
            
            time.sleep(sleep_needed)

if __name__=="__main__":
    run_pipeline()

