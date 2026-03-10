#!/bin/bash

OUTPUT_FILE=$1

for w in 1 5 10 25 50
do
  echo "Running test with $w workers..."
  uv run load_test.py --output-file "$OUTPUT_FILE" --workers $w
done