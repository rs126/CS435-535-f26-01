# Project #4: Data Science with Spark

* Authors: Mason Swanson, Rio Salinas, Ian Wall
* Class: CS435-535 Section 1
* Semester: Fall 2026

## Overview

This program performs analysis on the IMDB media database to answer nine different questions.

## Reflection



## Compiling and Using

To run this program, you first need to create the parquet files. You can run this python script on the cluster
```bash
spark-submit --master yarn --deploy-mode cluster --num-executors 4 make_parquets.py
```

This will generate the parquets using the tsv files from the directory specified within this `make_parquets.py` file as "TSV_PATH". The parquets will be output to the path specified by "OUT_PATH"

To run our analysis on the dataset, use
```bash
spark-submit --master yarn --deploy-mode cluster --num-executors 4 run_imdb.py
```

This will use the directory for parquets specified with "INPUT_PATH", and it will run all of the questions on it. Outputs will be directed to the console.

## Optimization 

The first optimization to our project was the use of parquet files. Parquet files are a much more efficient way to store information as they can also be easily compressed. For our project it took a roughly 10 gigabyte directory down to a 2.5 gigabyte directory. Reading parquet files is also much faster, however we converted the dataset into parquet files at the start so we are unable to time the difference in performance. The drawback of parquet files is that it takes time to read the original dataset and save them as parquets, a schema must also be defined as this information is built into the file. This cost only occurs once and gives a great benefit in saving space and time in the future. 

Unoptimized run time:
```
real    6m31.649s
user    0m8.474s
sys     0m0.742s
```
Setting the correct number of partitions is important. The amount should be 3 – 4x the number of cores. Too few partitions and the cores will remain idle, too many partitions and you will have unnecessary memory overhead for minimal performance bonus. In this case there are 16 cores in use by default on the cscluster so between 50 – 60 would be ideal. For this run 60 is used.

Partition optimization run time:
```
real    5m52.771s
user    0m8.645s
sys     0m0.763s
```

Because most of the work is distributed across machines the user and sys times are not very useful, however real is a potentially meaningful metric. This is not definitive proof that the optimization had a meaningful impact on runtime, the job completing 30 seconds sooner may be caused by other factors, however the optimization potentially helped.


``` 
real    5m31.402s
user    0m8.896s
sys     0m0.871s
```
In this situation its also difficult to tell if the optimization from caching was meaningful. The time difference from partitioning was only about 20 seconds which is significant enough to be noticed but impossible to tell exactly why given the fact we are running in the distributed system that is the CS Cluster. In this situation its also possible that we ran it at a time where not as many students or faculty were using it, so other system resources on the cluster were free to run our program. However, in real life you may never know when an optimization may be helpful so if things like caching are considered a best practice, its likely that it should be included anyways, given the proper system resources are available. 

## Testing

A small version of the IMDB dataset was created with a selection of hand picked and created rows. This is included in the `datasamples/` directory of this repository. The output of running `run_imdb.py` on this dataset is:
```
=========================
Data Explorations
=========================
  +----------------------------------------------------+
  |1. What were the 3 highest rated movies in Türkiye? |
  +----------------------------------------------------+

+---------+------------------+-------------------------------------+---------+-------------+
|tconst   |title             |originalTitle                        |startYear|averageRating|
+---------+------------------+-------------------------------------+---------+-------------+
|tt300    |Fazla yönetmen var|Too many directors                   |2011     |8.2          |
|tt0283877|Amerikan Sapığı 2 |American Psycho II: All American Girl|2002     |3.7          |
+---------+------------------+-------------------------------------+---------+-------------+
```
These are the only two films listed with Turkish localizations, so this passes.

```
  +-------------------------------------------------------------------------+
  |2. Who was/were the writer(s) of the lowest rated episode of the highest |
  |   rated TV show series?                                                 |
  +-------------------------------------------------------------------------+

Best show's worst episode:  Good Show Season 1 Episode 1
Writers:
+------------+---------+
|primaryName |birthYear|
+------------+---------+
|Hugh Neutron|2001     |
|John Gleep  |2000     |
+------------+---------+
```
*Good Show* boasts higher ratings than *Bad Show*, but Season 1 Episode 1 is *Good Show Bad episode*, which was directed by Hugh Neutron and John Gleep. These two shows are the only two shows in the testing set.

```
  +-----------------------------------------------------------------+
  |3. Who were the directors for the movie with the most directors? |
  +-----------------------------------------------------------------+

+-----------------+---------+
|primaryName      |birthYear|
+-----------------+---------+
|Hugh Neutron     |2001     |
|John Gleep       |2000     |
|Jacob Lash       |1943     |
|Mila Kunis       |1983     |
|Charles Officer  |1975     |
|Bret Easton Ellis|1964     |
+-----------------+---------+
```
The movie *Too many directors* (Released as *Fazla yönetmen var* in Turkey and *Gaty köp direktorlar* in Turkmenistan) has a bunch of randomly picked names as directors. The results line up.

```
  +------------------------------------------------------------------------+
  |4. What is the highest rated movie for each region? Display 10 of them. |
  +------------------------------------------------------------------------+

+------+-----------------------------------------------+---------+---------+-------------+--------+
|region|title                                          |tconst   |startYear|averageRating|numVotes|
+------+-----------------------------------------------+---------+---------+-------------+--------+
|BR    |Psicopata Americano 2                          |tt0283877|2002     |3.7          |19978   |
|CA    |American Psycho 2                              |tt0283877|2002     |3.7          |19978   |
|CZ    |Americké psycho 2                              |tt0283877|2002     |3.7          |19978   |
|DE    |American Psycho II: Der Horror geht weiter     |tt0283877|2002     |3.7          |19978   |
|DK    |American Psycho 2                              |tt0283877|2002     |3.7          |19978   |
|EE    |Ameerika psühhopaat 2                          |tt0283877|2002     |3.7          |19978   |
|ES    |American psycho 2: El legado de Patrick Bateman|tt0283877|2002     |3.7          |19978   |
|FI    |Amerikan psyko 2                               |tt0283877|2002     |3.7          |19978   |
|FR    |American Psycho 2                              |tt0283877|2002     |3.7          |19978   |
|GB    |American Psycho 2                              |tt0283877|2002     |3.7          |19978   |
+------+-----------------------------------------------+---------+---------+-------------+--------+
only showing top 10 rows
```
*American Psycho 2* was directly ported from the original IMDB dataset, so it retains all of its localizations, so for all of these regions shown, it ended up being the only valid movie making it the highest rated for that reason. This is despite the movie being *really* bad and boasting a pitiful 3.7/10 rating.

```
  +--------------------------------------------------------------------------------------------------------------------------------------------------------+
  |5. Which directors release the lowest rated titles on average, display the 5 lowest. Each director must have directed at least 5 titles to be included. |
  +--------------------------------------------------------------------------------------------------------------------------------------------------------+

+----------+-----------------+----------+
|director  |averageRating    |titleCount|
+----------+-----------------+----------+
|Jacob Lash|5.033333333333333|6         |
|John Gleep|8.17             |10        |
+----------+-----------------+----------+
```
Jacob lash and John Gleep are the only two directors in the set who have directed at least 5 films. Lash's films are also rather lackluster, especially in comparison to Gleep's. This is reflected in the average ratings.

```
  +------------------------------------------------------------------------------------------------------------+
  |6. Starting from the year 2000, what is the most popular title for each year and what is its name and type. |
  +------------------------------------------------------------------------------------------------------------+

+----+-------------------------------------+---------+--------+-------------+
|year|title                                |type     |numVotes|averageRating|
+----+-------------------------------------+---------+--------+-------------+
|2002|American Psycho II: All American Girl|movie    |19978   |3.7          |
|2011|Rake                                 |movie    |67000   |8.2          |
|2012|Sanguine Retreat                     |movie    |34400   |8.3          |
|2013|Love Bites                           |movie    |66660   |8.4          |
|2014|Nox Nostra                           |movie    |74563   |9.2          |
|2015|New Money                            |movie    |90923   |9.8          |
|2016|Good Show Good Episode               |tvEpisode|50000   |9.9          |
|2017|Bad Show Good Episode                |tvEpisode|50000   |9.0          |
|2022|The Lash made another one            |movie    |500000  |2.2          |
|2023|I didn't learn my lesson             |movie    |500000  |1.0          |
+----+-------------------------------------+---------+--------+-------------+
```
The only years with more than one release in the test set are 
- 2011 with *Too many Directors* and *Rake*
- 2014 with *Nox Nostra* and *Good Show*
- 2015 with *New Money* and *Good Show Bad Episode*
- 2016 with *Bad Show*, *Bad Show Bad Episode*, *Good Show Good Episode*
- 2022 with *Lash Movie*, *Lash Movie 2*, *The Lash made another one*
- 2023 with *Please come back I'm sorry* and *I didn't learn my lesson*

Popularity here is measured by the number of votes, then average rating
```
  +-----------------------------------------------------------------------------------------+
  |7. Since 1990 what were the longest movies of each year and what are their IMDB ratings? |
  +-----------------------------------------------------------------------------------------+

+---------+-------------------------------------+----------+-------------+
|startYear|originalTitle                        |MaxRuntime|averageRating|
+---------+-------------------------------------+----------+-------------+
|2023     |I didn't learn my lesson             |1000000   |1.0          |
|2022     |The Lash made another one            |20000     |2.2          |
|2017     |Bad Show Good Episode                |19        |9.0          |
|2016     |Bad Show Bad Episode                 |21        |1.0          |
|2015     |Good Show Bad Episode                |21        |3.2          |
|2014     |Good Show                            |20        |9.2          |
|2011     |Too many directors                   |15        |8.2          |
|2002     |American Psycho II: All American Girl|88        |3.7          |
+---------+-------------------------------------+----------+-------------+
```
All of Jacob Lash's movies are obscenely long, with the exception being his apology film. These dominate runtimes for each year. Results are sorted by year descending.

```
  +---------------------------------------------------------------------------------------------------------------------------------------+
  |8. For each year from 2000 to 2026 what 3 movies had the largest cast and crew and then of this set, what had the highest IMDB rating? |
  +---------------------------------------------------------------------------------------------------------------------------------------+

+---------+-------------------------------------+--------------+------+
|startYear|originalTitle                        |numCastandCrew|Rating|
+---------+-------------------------------------+--------------+------+
|2002     |American Psycho II: All American Girl|20            |3.7   |
|2011     |Too many directors                   |6             |8.2   |
|2014     |Good Show                            |1             |9.2   |
|2015     |Good Show Bad Episode                |3             |3.2   |
|2016     |Good Show Good Episode               |2             |9.9   |
|2016     |Bad Show                             |1             |1.1   |
|2016     |Bad Show Bad Episode                 |2             |1.0   |
|2017     |Bad Show Good Episode                |2             |9.0   |
|2022     |Lash Movie                           |2             |7.3   |
|2022     |Lash Movie 2                         |1             |6.2   |
|2022     |The Lash made another one            |1             |2.2   |
|2023     |Please come back I'm sorry           |1             |5.3   |
|2023     |I didn't learn my lesson             |1             |1.0   |
+---------+-------------------------------------+--------------+------+
```
By year ascending, the top 3 (if there are 3) movies are picked so only the films with the largest cast and crew are kept. Then within these clumps of 3 (or less), they are sorted by rating descending.

```
  +--------------------------------------------------------------------------------------------------------------------------------------+
  |9. For each year from 2000 to 2026 what 3 movies had the largest cast and crew and then of this set, what had the lowest IMDB rating? |
  +--------------------------------------------------------------------------------------------------------------------------------------+

+---------+-------------------------------------+--------------+------+
|startYear|originalTitle                        |NumCastandCrew|Rating|
+---------+-------------------------------------+--------------+------+
|2002     |American Psycho II: All American Girl|20            |3.7   |
|2011     |Too many directors                   |6             |8.2   |
|2014     |Good Show                            |1             |9.2   |
|2015     |Good Show Bad Episode                |3             |3.2   |
|2016     |Bad Show Bad Episode                 |2             |1.0   |
|2016     |Bad Show                             |1             |1.1   |
|2016     |Good Show Good Episode               |2             |9.9   |
|2017     |Bad Show Good Episode                |2             |9.0   |
|2022     |The Lash made another one            |1             |2.2   |
|2022     |Lash Movie 2                         |1             |6.2   |
|2022     |Lash Movie                           |2             |7.3   |
|2023     |I didn't learn my lesson             |1             |1.0   |
|2023     |Please come back I'm sorry           |1             |5.3   |
+---------+-------------------------------------+--------------+------+
```
Similar to the previous, but now sorted with rating in ascending order. Note that 2016's ordering swapped, along with 2022 and 2023.

## Results
```
  +----------------------------------------------------+
  |1. What were the 3 highest rated movies in Türkiye? |
  +----------------------------------------------------+

+---------+-----------------------------+-----------------------------------+---------+-------------+
|tconst   |title                        |originalTitle                      |startYear|averageRating|
+---------+-----------------------------+-----------------------------------+---------+-------------+
|tt0111161|Esaretin Bedeli              |The Shawshank Redemption           |1994     |9.3          |
|tt0068646|Baba                         |The Godfather                      |1972     |9.2          |
|tt0259534|Ramayana: Prens Rama Efsanesi|Ramayana: The Legend of Prince Rama|1993     |9.1          |
+---------+-----------------------------+-----------------------------------+---------+-------------+
```

```
  +-------------------------------------------------------------------------+
  |2. Who was/were the writer(s) of the lowest rated episode of the highest |
  |   rated TV show series?                                                 |
  +-------------------------------------------------------------------------+

Best show's worst episode:  Breaking Bad Season 4 Episode 3
Writers:
+--------------+---------+
|primaryName   |birthYear|
+--------------+---------+
|Sam Catlin    |1968     |
|Vince Gilligan|1967     |
+--------------+---------+
```

```
  +-----------------------------------------------------------------+
  |3. Who were the directors for the movie with the most directors? |
  +-----------------------------------------------------------------+

+---------------------+---------+
|primaryName          |birthYear|
+---------------------+---------+
|José Pedro Lopes     |1982     |
|Gavin Rye            |1982     |
|Gus Krieger          |1984     |
|J.D. Brown           |NULL     |
|Ray Sullivan         |1984     |
|Jeff Chitty          |1976     |
|Richard S. Sargent   |1983     |
|Evan Marlowe         |NULL     |
|Bobby Browne         |NULL     |
|K. Pervaiz           |NULL     |
|Brian Lockyer        |NULL     |
|David M. Dawson      |NULL     |
|Matthew R. Corbett   |NULL     |
|Victor Druillet      |NULL     |
|Jason Wright         |NULL     |
|Norman Bosse-Platière|NULL     |
|Gav Chuckie Steel    |NULL     |
|Peter Murfet         |1980     |
|Chris Wells          |NULL     |
|Craig Stewart        |NULL     |
|Maude Michaud        |1983     |
|N. Andrew Elliot     |NULL     |
|Rubel Rafael Ahmed   |NULL     |
|Matt Stuertz         |NULL     |
|Oliver Tietgen       |NULL     |
|Michael Kyne         |NULL     |
|James Chappell       |NULL     |
|Patrick Irving       |NULL     |
|David Bornstein      |NULL     |
|Steven Hugh Nelson   |NULL     |
|Josh Cook            |NULL     |
|Ruben Rodriguez      |NULL     |
|Graham Hart          |1987     |
|Corey Norman         |NULL     |
|Ivan Vanya Gallegos  |NULL     |
|Satinder Chumber     |NULL     |
|Brandon Hunt         |NULL     |
|Trevor Davies        |NULL     |
|Ferran Brooks        |1973     |
|R.J. Wilson          |NULL     |
|Chris Hebert         |1984     |
|Thom Newell          |NULL     |
|Mark J. Blackman     |NULL     |
|Lex Ortega           |1980     |
|Pedro Santasmarinas  |NULL     |
|Kate Fagan           |NULL     |
|L.M. Harter          |NULL     |
|Matt Groves          |NULL     |
|Dominic Mendez       |1990     |
|David Royal          |NULL     |
|Jordan Wippell       |NULL     |
|John Stewart         |NULL     |
|Dan Fisk             |NULL     |
|William Higo         |NULL     |
|Patrick Langille     |NULL     |
|Bo! Campbell         |NULL     |
|Rob Sales            |NULL     |
|Toni Tikkanen        |NULL     |
|Liz Salvato          |NULL     |
|Ryan Henry Knight    |2000     |
|Steven Payne         |NULL     |
|Félix Catala         |NULL     |
|Timothy Thomas       |NULL     |
|Curt Dennis          |NULL     |
|James Farris         |NULL     |
|Dimitri Castiglioni  |NULL     |
|M.J. Koleszar        |NULL     |
|Daniel Tripod        |NULL     |
|Raul Rosco Guerrero  |NULL     |
|Frank Appache        |NULL     |
|Adrian G. de la Peña |NULL     |
|Melanie Coleman      |NULL     |
|Mark Scheetz         |NULL     |
|Zeke Arredondo       |NULL     |
|Allan Harvey         |NULL     |
|Patrick Rea          |1980     |
|Travis Zariwny       |NULL     |
|Shane Ryan-Reid      |NULL     |
|Louis Bottino        |NULL     |
|Nigel Jones          |NULL     |
|Steven Bray          |NULL     |
|Doug Turner          |NULL     |
|James Raynor         |1984     |
|Craig Ouellette      |NULL     |
|Paul Campion         |1967     |
|Jay Wade Edwards     |NULL     |
|Shane Free           |NULL     |
|A Normale Jef        |NULL     |
+---------------------+---------+
```

```
  +------------------------------------------------------------------------+
  |4. What is the highest rated movie for each region? Display 10 of them. |
  +------------------------------------------------------------------------+

+------+--------------------------------------+----------+---------+-------------+--------+
|region|title                                 |tconst    |startYear|averageRating|numVotes|
+------+--------------------------------------+----------+---------+-------------+--------+
|AD    |La asistenta                          |tt27543632|2025     |6.7          |211914  |
|AE    |The Shawshank Redemption              |tt0111161 |1994     |9.3          |3261514 |
|AF    |I Am You                              |tt7011130 |2019     |7.7          |1066    |
|AG    |Sensatez y sentimiento                |tt13609648|2026     |7.2          |9582    |
|AL    |Kumbari                               |tt0068646 |1972     |9.2          |2270488 |
|AM    |Yot'                                  |tt0114369 |1995     |8.6          |2074958 |
|AN    |Buladó                                |tt12182440|2020     |6.5          |1314    |
|AO    |Confissões de Um Super-Herói          |tt1016164 |2007     |7.1          |2300    |
|AR    |Sueño de Libertad                     |tt0111161 |1994     |9.3          |3261514 |
|AT    |Rascal Does Not Dream of a Dear Friend|tt39927807|2026     |9.5          |1831    |
+------+--------------------------------------+----------+---------+-------------+--------+
```

```
  +--------------------------------------------------------------------------------------------------------------------------------------------------------+
  |5. Which directors release the lowest rated titles on average, display the 5 lowest. Each director must have directed at least 5 titles to be included. |
  +--------------------------------------------------------------------------------------------------------------------------------------------------------+

+-----------------+------------------+----------+
|director         |averageRating     |titleCount|
+-----------------+------------------+----------+
|Mojtaba Asadipour|1.0999999999999999|6         |
|Sammie Lei       |1.125             |8         |
|Andrey Gromov    |1.1453488372093026|86        |
|Maxim Gromov     |1.1666666666666667|6         |
|Aleksandr G.     |1.17              |10        |
+-----------------+------------------+----------+
```

```
  +------------------------------------------------------------------------------------------------------------+
  |6. Starting from the year 2000, what is the most popular title for each year and what is its name and type. |
  +------------------------------------------------------------------------------------------------------------+

+----+-------------------------------------------------+--------+--------+-------------+
|year|title                                            |type    |numVotes|averageRating|
+----+-------------------------------------------------+--------+--------+-------------+
|2000|Gladiator                                        |movie   |1893218 |8.5          |
|2001|The Lord of the Rings: The Fellowship of the Ring|movie   |2250168 |8.9          |
|2002|The Lord of the Rings: The Two Towers            |movie   |1995232 |8.8          |
|2003|The Lord of the Rings: The Return of the King    |movie   |2205977 |9.0          |
|2004|Eternal Sunshine of the Spotless Mind            |movie   |1201768 |8.3          |
|2005|Batman Begins                                    |movie   |1752900 |8.2          |
|2006|The Prestige                                     |movie   |1639247 |8.5          |
|2007|No Country for Old Men                           |movie   |1221313 |8.2          |
|2008|The Dark Knight                                  |movie   |3247303 |9.1          |
|2009|Inglourious Basterds                             |movie   |1828434 |8.4          |
|2010|Inception                                        |movie   |2886544 |8.8          |
|2011|Game of Thrones                                  |tvSeries|2681502 |9.2          |
|2012|The Dark Knight Rises                            |movie   |2036903 |8.4          |
|2013|The Wolf of Wall Street                          |movie   |1836851 |8.2          |
|2014|Interstellar                                     |movie   |2630131 |8.7          |
|2015|Mad Max: Fury Road                               |movie   |1226535 |8.1          |
|2016|Stranger Things                                  |tvSeries|1752621 |8.6          |
|2017|Logan                                            |movie   |946186  |8.1          |
|2018|Avengers: Infinity War                           |movie   |1422239 |8.4          |
|2019|Joker                                            |movie   |1735376 |8.3          |
|2020|Tenet                                            |movie   |715552  |7.3          |
|2021|Dune                                             |movie   |1100251 |8.0          |
|2022|The Batman                                       |movie   |956621  |7.8          |
|2023|Oppenheimer                                      |movie   |1110362 |8.2          |
|2024|Dune: Part Two                                   |movie   |804068  |8.4          |
|2025|Sinners                                          |movie   |539478  |7.5          |
|2026|Project Hail Mary                                |movie   |594565  |8.2          |
+----+-------------------------------------------------+--------+--------+-------------+
```

```
  +-----------------------------------------------------------------------------------------+
  |7. Since 1990 what were the longest movies of each year and what are their IMDB ratings? |
  +-----------------------------------------------------------------------------------------+

+---------+-----------------------------------------+----------+-------------+
|startYear|originalTitle                            |MaxRuntime|averageRating|
+---------+-----------------------------------------+----------+-------------+
|2021     |Tokyo 2020: XVI Summer Paralympic Games  |17280     |7.8          |
|2020     |Ambiancé                                 |43200     |2.9          |
|2019     |100                                      |59460     |7.7          |
|2016     |IT: A Novel                              |2695      |9.3          |
|2013     |Fellatio Japan                           |6834      |8.8          |
|2012     |Logistics                                |51420     |6.2          |
|2011     |The Longest Video on YouTube: 596.5 Hours|35791     |8.3          |
|2007     |The Angry Grandpa Show                   |3692080   |8.1          |
|2006     |Matrjoschka                              |5700      |5.4          |
|2004     |Beijing 2003                             |9000      |7.4          |
|2003     |A Clash of Kings                         |2232      |9.6          |
|1996     |Kamber Aga                               |1500      |5.7          |
|1994     |Woodstock '94                            |2580      |9.4          |
|1993     |24 Hour Psycho                           |1440      |5.5          |
|1991     |The Sharing Circle                       |8400      |6.8          |
+---------+-----------------------------------------+----------+-------------+
```

```
  +---------------------------------------------------------------------------------------------------------------------------------------+
  |8. For each year from 2000 to 2026 what 3 movies had the largest cast and crew and then of this set, what had the highest IMDB rating? |
  +---------------------------------------------------------------------------------------------------------------------------------------+

+---------+-----------------------------------------------------------+--------------+------+
|startYear|originalTitle                                              |numCastandCrew|Rating|
+---------+-----------------------------------------------------------+--------------+------+
|2000     |Funhouse                                                   |21            |9.5   |
|2000     |Luffy Tatsu! Uragirareta Yakusoku no Ketsumatsu!           |17            |9.4   |
|2000     |The Knight in White Satin Armor                            |22            |9.3   |
|2001     |The Secret Box/Band Geeks                                  |22            |9.8   |
|2001     |Once More, with Feeling                                    |24            |9.7   |
|2001     |The Body                                                   |23            |9.7   |
|2002     |Jurassic Bark                                              |25            |9.5   |
|2002     |Koeteiku! Arabasta ni Ame ga Furu!                         |18            |9.5   |
|2002     |Whitecaps                                                  |21            |9.4   |
|2003     |Ichioku no Otoko! Sekai Saikou Kenryoku to Kaizoku Kurohige|17            |9.4   |
|2003     |Chosen                                                     |24            |9.3   |
|2003     |Bad Dreams                                                 |19            |9.2   |
|2004     |My Screwup                                                 |22            |9.7   |
|2004     |Long Term Parking                                          |19            |9.7   |
|2004     |The Last One                                               |18            |9.6   |
|2005     |Everyone's Waiting                                         |20            |9.9   |
|2005     |Choujin Shutainâ no ikari                                  |24            |9.8   |
|2005     |All Alone                                                  |20            |9.7   |
|2006     |Dora's World Adventure!                                    |26            |9.8   |
|2006     |Ikitai to Ie! Oretachi wa Nakama da!!                      |18            |9.7   |
+---------+-----------------------------------------------------------+--------------+------+
```

```
  +--------------------------------------------------------------------------------------------------------------------------------------+
  |9. For each year from 2000 to 2026 what 3 movies had the largest cast and crew and then of this set, what had the lowest IMDB rating? |
  +--------------------------------------------------------------------------------------------------------------------------------------+

+---------+-----------------------------------+--------------+------+
|startYear|originalTitle                      |NumCastandCrew|Rating|
+---------+-----------------------------------+--------------+------+
|2000     |Titanic - La leggenda continua     |16            |1.5   |
|2000     |Battlefield Earth                  |21            |2.5   |
|2000     |2001: A Space Travesty             |18            |3.5   |
|2001     |Glitter                            |19            |2.5   |
|2001     |Vercingétorix                      |19            |2.8   |
|2001     |Ticker                             |23            |3.5   |
|2002     |Ben & Arthur                       |13            |1.9   |
|2002     |Home Alone 4: Taking Back the House|21            |2.6   |
|2002     |Shark Attack 3: Megalodon          |21            |2.9   |
|2003     |Superbabies: Baby Geniuses 2       |19            |1.5   |
|2003     |From Justin to Kelly               |20            |1.9   |
|2003     |House of the Dead                  |21            |2.2   |
|2004     |Daniel der Zauberer                |13            |1.2   |
|2004     |Zombie Nation                      |16            |1.5   |
|2004     |The Hillz                          |16            |2.0   |
|2005     |Son of the Mask                    |21            |2.3   |
|2005     |Alone in the Dark                  |20            |2.4   |
|2005     |Death Tunnel                       |15            |2.6   |
|2006     |Dünyayi Kurtaran Adam'in Oglu      |19            |1.6   |
|2006     |Keloglan Karaprens'e Karsi         |17            |1.6   |
+---------+-----------------------------------+--------------+------+
```


## Sources used



----------
This README template is using Markdown. Here is a quick cheat sheet on Markdown tags:
[https://www.markdownguide.org/cheat-sheet/](https://www.markdownguide.org/cheat-sheet/).
To preview your README.md output, you can view it on GitHub or in eclipse.
