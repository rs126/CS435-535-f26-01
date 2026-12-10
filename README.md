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

## Testing


## Optimization 

The first optimization to our project was the use of parquet files. Parquet files are a much more efficient way to store information as they can also be easily compressed. For our project it took a roughly 10 gigabyte directory down to a 2.5 gigabyte directory. Reading parquet files is also much faster, however we converted the dataset into parquet files at the start so we are unable to time the difference. The drawback of parquet files is that it takes time to read the original dataset and save them as parquets, a schema must also be defined as this information is built into the file. This cost only occurs once and gives a great benefit in saving space and time in the future. 


## Results 



## Sources used



----------
This README template is using Markdown. Here is a quick cheat sheet on Markdown tags:
[https://www.markdownguide.org/cheat-sheet/](https://www.markdownguide.org/cheat-sheet/).
To preview your README.md output, you can view it on GitHub or in eclipse.
