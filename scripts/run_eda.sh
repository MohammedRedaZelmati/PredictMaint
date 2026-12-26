#!/usr/bin/env bash
# Exploratory analysis on Silver (train) and Bronze (test). Stop spark-archive and spark-inference first.
set -euo pipefail

spark-submit --master spark://spark-master:7077 batch/eda.py
