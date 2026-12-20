#!/bin/sh
# macOS: make torch, faiss, scikit-learn and xgboost share one OpenMP library.
# Separate copies crash or hang when these packages are used together.
# Run again after installing or upgrading any of them. Needs: brew install libomp
set -e
cd "$(dirname "$0")"
OMP="$(brew --prefix libomp)/lib/libomp.dylib"
[ -f "$OMP" ] || { echo "Missing $OMP. Run: brew install libomp"; exit 1; }
for f in .venv/lib/python3.12/site-packages/faiss/.dylibs/libomp.dylib \
         .venv/lib/python3.12/site-packages/torch/lib/libomp.dylib \
         .venv/lib/python3.12/site-packages/sklearn/.dylibs/libomp.dylib; do
  if [ -f "$f" ] && [ ! -L "$f" ]; then
    mv "$f" "$f.orig"
    ln -s "$OMP" "$f"
    echo "fixed $f"
  fi
done
echo "OpenMP is shared"
