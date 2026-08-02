#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

unzip -o "$PROJECT_DIR/data/archive.zip" -d "$PROJECT_DIR/data/input"

echo "Dropped tiktok_google_play_reviews.csv into data/input/ -- the FileSensor should pick it up on its next poke."
