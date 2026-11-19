#!/usr/bin/env bash
# Download the US Accidents dataset from Kaggle into data/raw.
# Run inside the container with `make download` (credentials come from .env).
# Fallback: download the zip manually from
# https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents and unzip it into data/raw.
set -euo pipefail

DEST="data/raw"
SLUG="sobhanmoosavi/us-accidents"
mkdir -p "$DEST"

if compgen -G "$DEST/*.csv" > /dev/null; then
  echo "CSV already present in $DEST, nothing to do:"
  ls -lh "$DEST"/*.csv
  exit 0
fi

if [[ -z "${KAGGLE_API_TOKEN:-}" && ( -z "${KAGGLE_USERNAME:-}" || -z "${KAGGLE_KEY:-}" ) ]]; then
  echo "ERROR: set KAGGLE_API_TOKEN (new token) or KAGGLE_USERNAME + KAGGLE_KEY (legacy) in .env." >&2
  echo "Copy .env.example to .env and fill it in, or download the dataset manually into $DEST." >&2
  exit 1
fi

kaggle datasets download -d "$SLUG" -p "$DEST" --unzip
ls -lh "$DEST"
