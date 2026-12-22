# 1. Raw Profiling
hadoop fs -rm -r -f project/profile_out
hadoop jar amazon_mr.jar AmazonProfile project/raw/Video_Games.jsonl project/profile_out
hadoop fs -cat project/profile_out/part-*

# 2. Cleaning
hadoop fs -rm -r -f project/clean
hadoop jar amazon_mr.jar AmazonClean project/raw/Video_Games.jsonl project/clean

# 3. Raw & Clean Entity Stats
hadoop fs -rm -r -f project/stats_raw_out project/stats_clean_out project/profile_clean_out
hadoop jar amazon_mr.jar AmazonEntityStats project/raw/Video_Games.jsonl project/stats_raw_out
hadoop jar amazon_mr.jar AmazonEntityStats project/clean project/stats_clean_out
hadoop jar amazon_mr.jar AmazonProfile project/clean project/profile_clean_out
hadoop fs -cat project/profile_clean_out/part-*
