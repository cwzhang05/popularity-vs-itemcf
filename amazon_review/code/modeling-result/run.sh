INPUT="hdfs://nyu-dataproc-m/user/$USER/project/clean"

hadoop fs -ls "$INPUT" && python3 amazon_experiment.py \
  --trino 'http://192.168.1.70:8060' \
  --user "$USER" \
  --schema "hive.$USER" \
  --input "$INPUT" \
  --output results/rec_amazon
