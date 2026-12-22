rm -rf classes/*
javac -classpath $(hadoop classpath) -d classes AmazonProfile.java AmazonClean.java AmazonEntityStats.java
jar -cvf amazon_mr.jar -C classes/ .
