#!/bin/bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKUPS_DIR="$BASE_DIR/backups"

if [[ ! -d "$BACKUPS_DIR" ]]; then
  printf "No backups directory found at %s\n" "$BACKUPS_DIR"
  exit 1
fi

mapfile -t BACKUP_PATHS < <(find "$BACKUPS_DIR" -maxdepth 1 -mindepth 1 -type d -name 'run-*' | sort)

if [[ ${#BACKUP_PATHS[@]} -eq 0 ]]; then
  printf "No backup folders found under %s\n" "$BACKUPS_DIR"
  exit 1
fi

printf "Available backups:\n"
for i in "${!BACKUP_PATHS[@]}"; do
  printf "  [%d] %s\n" "$((i + 1))" "$(basename "${BACKUP_PATHS[$i]}")"
done

printf "\nSelect backup (number or full path): "
read -r SELECTION

if [[ "$SELECTION" =~ ^[0-9]+$ ]]; then
  INDEX=$((SELECTION - 1))
  if (( INDEX < 0 || INDEX >= ${#BACKUP_PATHS[@]} )); then
    printf "Invalid selection index: %s\n" "$SELECTION"
    exit 1
  fi
  SOURCE_BACKUP="${BACKUP_PATHS[$INDEX]}"
else
  if [[ -d "$SELECTION" ]]; then
    SOURCE_BACKUP="$SELECTION"
  elif [[ -d "$BACKUPS_DIR/$SELECTION" ]]; then
    SOURCE_BACKUP="$BACKUPS_DIR/$SELECTION"
  else
    printf "Selected backup path does not exist: %s\n" "$SELECTION"
    exit 1
  fi
fi

DB_SRC_LIB="$SOURCE_BACKUP/db-lib"
DB_SRC_LIB64="$SOURCE_BACKUP/db-lib64"

if [[ ! -d "$DB_SRC_LIB" && ! -d "$DB_SRC_LIB64" ]]; then
  printf "Backup %s does not contain db-lib or db-lib64\n" "$SOURCE_BACKUP"
  exit 1
fi

printf "\nSelected backup: %s\n" "$SOURCE_BACKUP"
printf "This will overwrite current Cognee DB files in .venv and restore ingest state files.\n"
printf "Continue? [y/N]: "
read -r CONFIRM

if [[ ! "$CONFIRM" =~ ^[Yy]$ ]]; then
  printf "Restore cancelled.\n"
  exit 0
fi

restore_tree() {
  local source_dir="$1"
  local target_dir="$2"

  if [[ ! -d "$source_dir" ]]; then
    return 0
  fi

  mkdir -p "$(dirname "$target_dir")"
  rm -rf "$target_dir"
  cp -a "$source_dir" "$target_dir"
}

restore_tree "$DB_SRC_LIB" "$BASE_DIR/.venv/lib/python3.14/site-packages/cognee/.cognee_system/databases"
restore_tree "$DB_SRC_LIB64" "$BASE_DIR/.venv/lib64/python3.14/site-packages/cognee/.cognee_system/databases"

for item in ingest_manifest.json ingest_failure_cache.json ingest_cache; do
  if [[ -e "$SOURCE_BACKUP/$item" ]]; then
    rm -rf "$BASE_DIR/$item"
    cp -a "$SOURCE_BACKUP/$item" "$BASE_DIR/$item"
  fi
done

printf "\nRestore completed.\n"
printf "You can now query restored data with the existing query tooling (GUI or Python scripts) in this repo.\n"
printf "Recommended next step: restart run_all.py so all processes pick up restored state.\n"
