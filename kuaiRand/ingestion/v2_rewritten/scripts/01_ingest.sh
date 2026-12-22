#!/usr/bin/env bash
# Step 1: download KuaiRand-1K, check it, and load the files the project uses into HDFS.

# Load the shared settings (00_config.sh): paths, names, and "stop at the first error".
source "$(dirname "$0")/00_config.sh"

# Download the archive (1.1 GB) from Zenodo directly onto the cluster, so the data never
# passes through a laptop. -c continues a partial download, so running the script again
# after an interruption does not start from zero, and a complete file is not downloaded twice.
mkdir -p "$DOWNLOAD"
wget -c -q --show-progress -O "$ARCHIVE" "$URL"

# Compare the archive's MD5 checksum with the one Zenodo publishes. md5sum -c prints
# "OK" when they match; on a mismatch (a broken or incomplete download) it fails, and the
# script stops before any damaged data reaches HDFS.
echo "$MD5  $ARCHIVE" | md5sum -c -

# Unpack only the files the project uses: the three interaction logs and the small user
# table (about 850 MB). The two video feature tables (3.5 GB) are not unpacked, because the
# recommendation methods use only user-item interactions (report, Section 2).
FILES="KuaiRand-1K/data/user_features_1k.csv"
for f in $LOGS; do
  FILES="$FILES KuaiRand-1K/data/$f"
done
tar -xzf "$ARCHIVE" -C "$DOWNLOAD" $FILES

# Create the raw-zone folders in HDFS and copy the files into them unchanged.
# -put -f overwrites a file that is already there, so the step can be repeated safely.
hdfs dfs -mkdir -p $RAW_LOGS $RAW_FEATURES
for f in $LOGS; do
  hdfs dfs -put -f "$DOWNLOAD/KuaiRand-1K/data/$f" $RAW_LOGS/
done
hdfs dfs -put -f "$DOWNLOAD/KuaiRand-1K/data/user_features_1k.csv" $RAW_FEATURES/

# Verify the copy: count the lines of each file in HDFS and compare them with the local
# file. Equal counts show that nothing was lost on the way. The table is saved to
# results/ingest_check.txt for the report.
{
  echo -e "file\tlocal_lines\thdfs_lines\thdfs_bytes"
  for f in $LOGS; do
    local_lines=$(wc -l < "$DOWNLOAD/KuaiRand-1K/data/$f")
    hdfs_lines=$(hdfs dfs -cat $RAW_LOGS/$f | wc -l)
    hdfs_bytes=$(hdfs dfs -du -s $RAW_LOGS/$f | awk '{print $1}')
    echo -e "$f\t$local_lines\t$hdfs_lines\t$hdfs_bytes"
  done
} | tee "$RESULTS/ingest_check.txt"
hdfs dfs -du -s -h $H/raw

# The data is now in HDFS, so the local copies are no longer needed. The archive is kept,
# so a rerun does not have to download it again.
rm -rf "$DOWNLOAD/KuaiRand-1K"
