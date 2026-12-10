from pyspark.sql.types import *
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import pyspark.sql.functions as F
from pyspark.sql.functions import countDistinct

import sys

INPUT_PATH = "./data"

# Fix stdin so it can handle encoding of file
stdin = open(sys.stdin.fileno(), encoding='iso-8859-1', mode='r')

# Create the spark session
spark = (SparkSession
         .builder
         .appName("IMDB Analysis")
         .getOrCreate()
        )

"""
name.basics
 |-- nconst: string (nullable = true)
 |-- primaryName: string (nullable = true)
 |-- birthYear: integer (nullable = true)
 |-- deathYear: integer (nullable = true)
 |-- primaryProfession: array (nullable = true)
 |    |-- element: string (containsNull = true)
 |-- knownForTitles: array (nullable = true)
 |    |-- element: string (containsNull = true)
"""
_name_basics = spark.read.parquet(f"{INPUT_PATH}/name.basics")

"""
title.akas
 |-- titleId: string (nullable = true)
 |-- ordering: integer (nullable = true)
 |-- title: string (nullable = true)
 |-- region: string (nullable = true)
 |-- language: string (nullable = true)
 |-- types: array (nullable = true)
 |    |-- element: string (containsNull = true)
 |-- attributes: array (nullable = true)
 |    |-- element: string (containsNull = true)
 |-- isOriginalTitle: boolean (nullable = true)
 """
_title_akas = spark.read.parquet(f"{INPUT_PATH}/title.akas")

"""
title.basics
 |-- tconst: string (nullable = true)
 |-- titleType: string (nullable = true)
 |-- primaryTitle: string (nullable = true)
 |-- originalTitle: string (nullable = true)
 |-- isAdult: boolean (nullable = true)
 |-- startYear: integer (nullable = true)
 |-- endYear: integer (nullable = true)
 |-- runtimeMinutes: integer (nullable = true)
 |-- genres: array (nullable = true)
 |    |-- element: string (containsNull = true)
 """
_title_basics = spark.read.parquet(f"{INPUT_PATH}/title.basics")

"""
title.crew
 |-- tconst: string (nullable = true)
 |-- directors: array (nullable = true)
 |    |-- element: string (containsNull = true)
 |-- writers: array (nullable = true)
 |    |-- element: string (containsNull = true)
 """
_title_crew = spark.read.parquet(f"{INPUT_PATH}/title.crew")

"""
title.episode
 |-- tconst: string (nullable = true)
 |-- parentTconst: string (nullable = true)
 |-- seasonNumber: integer (nullable = true)
 |-- episodeNumber: integer (nullable = true)
"""
_title_episode = spark.read.parquet(f"{INPUT_PATH}/title.episode")

"""
title.principals
 |-- tconst: string (nullable = true)
 |-- ordering: integer (nullable = true)
 |-- nconst: string (nullable = true)
 |-- category: string (nullable = true)
 |-- job: string (nullable = true)
 |-- characters: string (nullable = true)
"""
_title_principals = spark.read.parquet(f"{INPUT_PATH}/title.principals")

"""
title.ratings
 |-- tconst: string (nullable = true)
 |-- averageRating: double (nullable = true)
 |-- numVotes: long (nullable = true)
"""
_title_ratings = spark.read.parquet(f"{INPUT_PATH}/title.ratings")


# Helpful cached tables:

# Only the movies from the table
movie_basics = _title_basics.where(col('titleType') == 'movie')
movie_basics.cache()

                                      




print("""
=========================
Data Explorations
=========================
  +----------------------------------------------------+
  |1. What were the 3 highest rated movies in Türkiye? |
  +----------------------------------------------------+
""")

# Keep the ratings that meet a threshold saved
thresheld_ratings = _title_ratings.select(['tconst', 'averageRating']).where(col('numVotes') >= 5000)
thresheld_ratings.cache()
(
  movie_basics.select(['tconst', 'originalTitle', 'startYear'])
    # Filter out non-Turkish releases
    .join(
      # Merge title.akas with title.ratings, filtering akas by region and ratings by meeting a threshold
      _title_akas.select(['titleId', 'title'])
        .where(col('region') == 'TR')
        # Add average rating to each title
        .join(thresheld_ratings, col('tconst') == col('titleId'), 'inner'),
       'tconst', 'inner')    
    # Sort by average rating, descending
    .sort(col('averageRating'), ascending=False)
    # Show only relevant columns
    .select(['tconst', 'title', 'originalTitle', 'startYear', 'averageRating'])
    .show(3, truncate=False)
)

print("""
  +-------------------------------------------------------------------------+
  |2. Who was/were the writer(s) of the lowest rated episode of the highest |
  |   rated TV show series?                                                 |
  +-------------------------------------------------------------------------+
""")
best_show = (
  _title_basics.select(['tconst', 'primaryTitle'])
    .where(col('titleType') == 'tvSeries')
    .join(thresheld_ratings, 'tconst', 'inner')
    .sort(col('averageRating'), ascending=False)
    .first()
)

best_shows_worst_ep = (
  _title_episode.select(['seasonNumber', 'episodeNumber', 'tconst', 'parentTconst'])
  .where(col('parentTconst') == best_show.tconst)
  .join(_title_ratings.select(['tconst', 'averageRating']), 'tconst', 'inner')
  .sort(col('averageRating'))
  .first()
)
print("Best show's worst episode: ", best_show.primaryTitle, "Season", best_shows_worst_ep.seasonNumber, "Episode", best_shows_worst_ep.episodeNumber)

# show the writers
print("Writers:")
best_shows_worst_ep_writers = (
  _title_crew.select('writers')
    .where(col('tconst') == best_shows_worst_ep.tconst)
    .first()
    .writers
)

if (best_shows_worst_ep_writers is not None):
  (_name_basics.select(['primaryName', 'birthYear'])
     .where(col('nconst').isin(best_shows_worst_ep_writers))
     .show(truncate=False)
  )
else:
  print("No writers listed for this episode")

print("""
  +-----------------------------------------------------------------+
  |3. Who were the directors for the movie with the most directors? |
  +-----------------------------------------------------------------+
""")

most_directors = (
  _name_basics.select('primaryName', 'birthYear')
  .where(col('nconst').isin(
    movie_basics.select(['tconst'])
      .join(_title_crew.select(['directors', 'tconst']), 'tconst', 'inner')
      .where(col('directors').isNotNull())
      .sort(size('directors'), ascending=False)
      .first()
      .directors
  ))
)

most_directors.show(n=most_directors.count(), truncate=False)

print("""
  +------------------------------------------------------------------------+
  |4. What is the highest rated movie for each region? Display 10 of them. |
  +------------------------------------------------------------------------+
""")

small_akas = (
    _title_akas
    .select(
        col("titleId").alias("tconst"),
        "region",
        col("title").alias("regionalTitle")
    )
    .where(col("region").isNotNull())
)

small_title_basics = (
    _title_basics
    .where(col("titleType") == "movie")
    .select("tconst", "startYear")
)

small_ratings = (
    _title_ratings
    .where(col("averageRating").isNotNull())
    .where (col("numVotes") > 1000)
    .select("tconst", "averageRating", "numVotes")
)

movie_data = (
    small_akas
    .join(small_title_basics, "tconst", "inner")
    .join(small_ratings, "tconst", "inner")
)

movie_region = (
    movie_data.groupBy("region", "tconst")
    .agg(
        min("regionalTitle").alias("regionalTitle"),
        max("startYear").alias("startYear"),
        max("averageRating").alias("averageRating"),
        max("numVotes").alias("numVotes")
    )
)

highest_rated = (
    movie_region
    .groupBy("region")
    .agg(
        max(
            struct(
                col("averageRating"),
                col("numVotes"),
                col("tconst"),
                col("regionalTitle"),
                col("startYear")
            )
        ).alias("mostPopular")
    ).select(
        "region",
        col("mostPopular.regionalTitle").alias("title"),
        col("mostPopular.tconst").alias("tconst"),
        col("mostPopular.startYear").alias("startYear"),
        col("mostPopular.averageRating").alias("averageRating"),
        col("mostPopular.numVotes").alias("numVotes")
    )
)

highest_rated.sort("region").show(10, truncate=False)

print("""
  +--------------------------------------------------------------------------------------------------------------------------------------------------------+
  |5. Which directors release the lowest rated titles on average, display the 5 lowest. Each director must have directed at least 5 titles to be included. |
  +--------------------------------------------------------------------------------------------------------------------------------------------------------+
""")

lowest_rated_directors = (
    _title_crew
    .select(
        "tconst",
        explode("directors").alias("directorId")
    )
    .where(col("directorId").isNotNull())
    .dropDuplicates(["tconst", "directorId"])
    .join(
        _title_ratings.where(col("averageRating").isNotNull()),
        "tconst",
        "inner"
    )
    .groupBy("directorId")
    .agg(
        avg("averageRating").alias("averageRating"),
        countDistinct("tconst").alias("titleCount")
    )
    .where(col("titleCount") >= 5)
    .join(
        _name_basics.select(
            col("nconst").alias("directorId"),
            col("primaryName").alias("director")
        ),
        "directorId",
        "inner"
    )
    .select("director", "averageRating", "titleCount")
    .sort(col("averageRating").asc())
)

lowest_rated_directors.show(5, truncate=False)

print("""
  +------------------------------------------------------------------------------------------------------------+
  |6. Starting from the year 2000, what is the most popular title for each year and what is its name and type. |
  +------------------------------------------------------------------------------------------------------------+
""")

most_popular = (
    _title_basics
    .where(col("startYear") >= 2000)
    .select(
        "tconst",
        col("startYear").alias("year"),
        "primaryTitle",
        "titleType"
    )
    .join(
        _title_ratings,
        "tconst",
        "inner"
    )
    .groupBy("year")
    .agg(
        max(
            struct(
                col("numVotes"),
                col("averageRating"),
                col("primaryTitle"),
                col("titleType"),
                col("tconst")
            )
        ).alias("mostPopular")
    )
    .select(
        "year",
        col("mostPopular.primaryTitle").alias("title"),
        col("mostPopular.titleType").alias("type"),
        col("mostPopular.numVotes").alias("numVotes"),
        col("mostPopular.averageRating").alias("averageRating")
    )
    .sort("year")
)

most_popular.show(30, truncate=False)

spark.stop()
