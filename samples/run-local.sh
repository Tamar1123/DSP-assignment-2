#!/usr/bin/env bash
# Runs both Job 1 implementations on the mock dataset with Hadoop's LocalJobRunner.
# Run inside the devcontainer (JDK 8):  samples/run-local.sh
set -euo pipefail
cd "$(dirname "$0")/.."
mvn -q -B -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt):samples"
OUT=target/local-out
rm -rf "$OUT"; mkdir -p "$OUT"
for style in pairs stripes; do
  CLASS=com.dsp.NgramParser$([ "$style" = pairs ] && echo Pairs || echo Stripes)
  for comb in true false; do
    dir="$OUT/$style-comb-$comb"
    log="$OUT/$style-comb-$comb.log"
    java -Dlog4j.configuration=file:$PWD/samples/log4j.properties -cp "$CP" "$CLASS" \
      -Dmapreduce.framework.name=local -Dfs.defaultFS=file:/// -Dinput.format=text -Duse.combiner=$comb \
      "file://$PWD/samples/mock-3gram.tsv" "file://$PWD/$dir" "file://$PWD/samples/mock-stopwords.txt" > "$log" 2>&1
    echo "== $style combiner=$comb =="
    cat "$dir/part-r-00000"
    grep -E "Map output records|Reduce input records|Combine (input|output) records|Reduce input groups|Map output bytes|Reduce shuffle bytes" "$log" | sed 's/^/   /'
  done
done
