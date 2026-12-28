#!/bin/bash
# Writes all six datasets of the validation package and compares them with the reference.
# Stores all coverage bins (--plot-fraction 1), so that every bin of the reference can be compared.
# Usage: ./validate.sh [package folder]     PYTHON needs pandas and pyarrow.
cd "$(dirname "$0")" || exit 1
package=${1:-$HOME/chr22_package}
python=${PYTHON:-/usr/bin/python3}
status=0
for x in ge:QTD000110 exon:QTD000111 tx:QTD000112 txrev:QTD000113 leafcutter:QTD000114 majiq:QTD001199; do
  method=${x%:*} dataset=${x#*:}
  echo "== $method"
  ./target/release/plotgen --method "$method" --dataset-id "$dataset" --package "$package" --out "out/$dataset.sqlite" --plot-fraction 1 &&
    "$python" -B "$package/code/compare_plot_sqlite.py" "$package/reference/$dataset.sqlite" "out/$dataset.sqlite" || status=1
done
exit $status
