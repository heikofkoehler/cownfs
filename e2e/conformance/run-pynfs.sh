#!/usr/bin/env bash
# Run the NFSv4.0 server tests of pynfs against $CHURNFS_SERVER. Leaves the
# output and results.tsv in /results. The status says whether the program ran
# to its end, not whether tests failed.
set -uo pipefail
LIMIT=${LIMIT:-2400}
mkdir -p /results
export PYTHONUNBUFFERED=1
cd /pynfs/nfs4.0
# INT and not TERM: pynfs then still writes what it has.
timeout -s INT -k 30 "$LIMIT" ./testserver.py "$CHURNFS_SERVER:/" --maketree -v \
  --showomit --out=/results/pynfs.pickle all < /dev/null 2>&1 | tee /results/output.log
status=${PIPESTATUS[0]}
echo "testserver.py ended with status $status after $SECONDS s"
python3 /conformance/results.py pynfs /results/pynfs.pickle /results/output.log > /results/results.tsv
