#!/usr/bin/env bash
# 4-way EMR ablation: impl.style=pairs, use.combiner=false.
# All flags are optional; see scripts/run-emr-config.sh --help.
exec "$(dirname "$0")/run-emr-config.sh" pairs false "$@"
