from pyspark.sql.types import *
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

OUT_PATH = "./data"

schema_akas = StructType([
    StructField("titleId", StringType(), True),
    StructField("ordering", IntegerType(), True),
    StructField("title", StringType(), True),
    StructField("region", StringType(), True),
    StructField("language", StringType(), True),
    StructField("types", StringType(), True), # array
    StructField("attributes", StringType(), True), # array
    StructField("isOriginalTitle", StringType(), True)
])

schema_title_basics = StructType([
    StructField("tconst", StringType(), True),
    StructField("titleType", StringType(), True),
    StructField("primaryTitle", StringType(), True),
    StructField("originalTitle", StringType(), True),
    StructField("isAdult", StringType(), True),
    StructField("startYear", IntegerType(), True), # yyyy
    StructField("endYear", IntegerType(), True), # yyyy
    StructField("runtimeMinutes", IntegerType(), True),
    StructField("genres", StringType(), True) # array
])

schema_crew = StructType([
    StructField("tconst", StringType(), True),
    StructField("directors", StringType(), True), # array of nconsts
    StructField("writers", StringType(), True) # array of nconsts
])

schema_episode = StructType([
    StructField("tconst", StringType(), True),
    StructField("parentTconst", StringType(), True),
    StructField("seasonNumber", IntegerType(), True),
    StructField("episodeNumber", IntegerType(), True)
])

schema_principals = StructType([
    StructField("tconst", StringType(), True),
    StructField("ordering", IntegerType(), True),
    StructField("nconst", StringType(), True),
    StructField("category", StringType(), True),
    StructField("job", StringType(), True),
    StructField("characters", StringType(), True)
])

schema_ratings = StructType([
    StructField("tconst", StringType(), True),
    StructField("averageRating", DoubleType(), True),
    StructField("numVotes", LongType(), True)
])

schema_name_basics = StructType([
    StructField("nconst", StringType(), True),
    StructField("primaryName", StringType(), True),
    StructField("birthYear", IntegerType(), True),
    StructField("deathYear", IntegerType(), True),
    StructField("primaryProfession", StringType(), True),
    StructField("knownForTitles", StringType(), True)
])

spark = (SparkSession
       .builder
       .appName("Saving as parquets")
       .getOrCreate())

# helper for reading tsv
def read_imdb_tsv(path, schema):
    return (
        spark.read
        .option("header", True)
        .option("sep", "\t")
        .option("nullValue", r"\N")
        .schema(schema)
        .csv(path)
    )

def convert_imdb_boolean(df, column):
  value = F.trim(F.col(column))

  return df.withColumn(
      column,
      F.when(value == "1", F.lit(True))
       .when(value == "0", F.lit(False))
       .otherwise(F.lit(None).cast("boolean"))
  )

def convert_to_arrays(df, columns):
    for column in columns:
        df = df.withColumn(
            column,
            F.split(F.col(column), ",")
        )

    return df

akas_file = "hdfs:///user/amit/data/imdb/title.akas.tsv"
akas = read_imdb_tsv(akas_file, schema_akas)
akas = convert_imdb_boolean(akas, "isOriginalTitle")
akas = convert_to_arrays(
    akas,
    ["types", "attributes"]
)

title_basics_file = "hdfs:///user/amit/data/imdb/title.basics.tsv"
title_basics = read_imdb_tsv(title_basics_file, schema_title_basics)
title_basics = convert_imdb_boolean(title_basics, "isAdult")
title_basics = convert_to_arrays(
    title_basics,
    ["genres"]
)

crew_file = "hdfs:///user/amit/data/imdb/title.crew.tsv"
crew = read_imdb_tsv(crew_file, schema_crew)
crew = convert_to_arrays(
    crew,
    ["directors", "writers"]
)

episode_file = "hdfs:///user/amit/data/imdb/title.episode.tsv"
episode = read_imdb_tsv(episode_file, schema_episode)

principals_file = "hdfs:///user/amit/data/imdb/title.principals.tsv"
principals = read_imdb_tsv(principals_file, schema_principals)

ratings_file = "hdfs:///user/amit/data/imdb/title.ratings.tsv"
ratings = read_imdb_tsv(ratings_file, schema_ratings)

name_basics_file = "hdfs:///user/amit/data/imdb/name.basics.tsv"
name_basics = read_imdb_tsv(name_basics_file, schema_name_basics)
name_basics = convert_to_arrays(
    name_basics,
    ["primaryProfession", "knownForTitles"]
)

# Save files
akas.write.parquet(f"{OUT_PATH}/title.akas")
title_basics.write.parquet(f"{OUT_PATH}/title.basics")
crew.write.parquet(f"{OUT_PATH}/title.crew")
episode.write.parquet(f"{OUT_PATH}/title.episode")
principals.write.parquet(f"{OUT_PATH}/title.principals")
ratings.write.parquet(f"{OUT_PATH}/title.ratings")
name_basics.write.parquet(f"{OUT_PATH}/name.basics")

spark.stop()