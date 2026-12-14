#!/bin/sh
set -eu

is_jdk8() {
    candidate=$1
    [ -x "$candidate/bin/java" ] && [ -x "$candidate/bin/javac" ] || return 1
    if "$candidate/bin/java" -version 2>&1 | grep -Eq 'version "1\.8([._"]|$)'; then
        return 0
    fi
    return 1
}

selected_jdk=
if [ -n "${JAVA_HOME-}" ] && is_jdk8 "$JAVA_HOME"; then
    selected_jdk=$JAVA_HOME
else
    for candidate in /usr/lib/jvm/*1.8* /usr/lib/jvm/java-8*; do
        if [ -d "$candidate" ] && is_jdk8 "$candidate"; then
            selected_jdk=$candidate
            break
        fi
    done
fi

if [ -z "$selected_jdk" ]; then
    echo "JDK 8 is required to run the test suite, but no JDK 8 installation was found." >&2
    echo "Set JAVA_HOME to a JDK 8 installation (including javac), or install one under /usr/lib/jvm." >&2
    exit 1
fi

export JAVA_HOME=$selected_jdk
export PATH="$JAVA_HOME/bin:$PATH"

SCRIPT_DIR=$(CDPATH= cd "$(dirname "$0")" && pwd)
cd "$SCRIPT_DIR/.."

# target/surefire-reports can be root-owned; rm -rf target/surefire-reports may be needed.
mvn -Denforcer.skip=true -DreportsDirectory=/tmp/rep -Dsurefire.useFile=false test
