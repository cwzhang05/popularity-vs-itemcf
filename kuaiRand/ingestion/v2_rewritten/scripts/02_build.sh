#!/usr/bin/env bash
# Step 2: compile the Java MapReduce code into one jar, kuairand.jar.

# Load the shared settings (00_config.sh).
source "$(dirname "$0")/00_config.sh"

# Start from an empty build folder, so no class from an older version stays in the jar.
rm -rf "$PROJECT/build"
mkdir -p "$PROJECT/build"

# Compile every Java file in src/. "yarn classpath" prints the locations of the cluster's
# own Hadoop libraries, so the code is compiled against exactly the Hadoop version that
# will run it.
javac -classpath "$(yarn classpath)" -d "$PROJECT/build" "$PROJECT"/src/*.java

# Pack the compiled classes into one jar, then list them as a check: there should be one
# class for every Java file, plus the counter enums (for example CleanDriver$CleanCounter).
jar -cf "$JAR" -C "$PROJECT/build" .
jar -tf "$JAR" | grep '\.class$'
