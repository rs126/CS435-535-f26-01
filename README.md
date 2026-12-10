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
spark-submit --master yarn --num-executors 4 make_parquets.py
```

This will generate the parquets using the tsv files from the directory specified within this `make_parquets.py` file as "TSV_PATH". The parquets will be output to the path specified by "OUT_PATH"

To run our analysis on the dataset, use
```bash
spark-submit --master yarn --num-executors 4 run_imdb.py
```

This will use the directory for parquets specified with "INPUT_PATH", and it will run all of the questions on it. Outputs will be directed to the console.

## Testing


## Results 



## Sources used



----------
This README template is using Markdown. Here is a quick cheat sheet on Markdown tags:
[https://www.markdownguide.org/cheat-sheet/](https://www.markdownguide.org/cheat-sheet/).
To preview your README.md output, you can view it on GitHub or in eclipse.
