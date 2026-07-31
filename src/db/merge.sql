CREATE EXTENSION IF NOT EXISTS file_fdw;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_foreign_server WHERE srvname = 'csv_files') THEN
        CREATE SERVER csv_files FOREIGN DATA WRAPPER file_fdw;
    END IF;
END $$;

DO $$
DECLARE
    -- 1. Initialize your file paths here
    NETFLIX_MOVIES_DATA TEXT := '/Users/kaushikkumar/GitHub/netflix_movies/data/netflix_movies.csv';
    NETFLIX_RATINGS_DATA TEXT := '/Users/kaushikkumar/GitHub/netflix_movies/data/netflix_ratings.csv'; 
    NETFLIX_CRITICS_DATA TEXT := '/Users/kaushikkumar/GitHub/netflix_movies/data/netflix_critics.csv';
BEGIN
    -- 2. Link CSV A to a virtual table (Adjust column names/types to match your CSV)
    -- show_id,type,title,director,cast,country,date_added,release_year,duration,description,genre,imdb_id
    EXECUTE format('
        CREATE FOREIGN TABLE IF NOT EXISTS temp_csv_a (
            show_id TEXT,
            "type" TEXT,
            title TEXT,
            director TEXT,
            "cast" TEXT,
            country TEXT,
            date_added DATE,
            release_year TEXT,
            duration INT,
            description TEXT,
            genre TEXT,
            imdb_id TEXT
        ) SERVER csv_files OPTIONS (filename %L, format %L, header %L)', 
        NETFLIX_MOVIES_DATA, 'csv', 'true'
    );

    -- 3. Link CSV B to a virtual table
    -- imdb_id,rotten_tomatoes_rating,metacritic_rating,imdb_rating
    EXECUTE format('
        CREATE FOREIGN TABLE IF NOT EXISTS temp_csv_b (
            imdb_id TEXT,
            rotten_tomatoes_rating TEXT,
            metacritic_rating TEXT,
            imdb_rating TEXT
        ) SERVER csv_files OPTIONS (filename %L, format %L, header %L)', 
        NETFLIX_RATINGS_DATA, 'csv', 'true'
    );

    -- 4. Join the files and save the output to your destination path
    EXECUTE format('
        COPY (
            SELECT 
                a.show_id,
                a.type,
                a.title,
                a.director,
                a.cast,
                a.country,
                a.date_added,
                a.release_year,
                a.duration,
                a.description,
                a.genre,
                a.imdb_id,
                b.rotten_tomatoes_rating,
                b.metacritic_rating,
                b.imdb_rating
            FROM temp_csv_a a
            INNER JOIN temp_csv_b b ON a.imdb_id = b.imdb_id
        ) TO %L WITH CSV HEADER', 
        NETFLIX_CRITICS_DATA
    );

    -- 5. Clean up the virtual table links
    DROP FOREIGN TABLE IF EXISTS temp_csv_a;
    DROP FOREIGN TABLE IF EXISTS temp_csv_b;

    RAISE NOTICE 'CSV Join complete. File saved to: %', NETFLIX_CRITICS_DATA;
END $$;
