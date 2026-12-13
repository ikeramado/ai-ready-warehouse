#!/bin/sh
# Install the DuckDB extensions T needs into .duckdb/extensions, inside the repo.
# The check runs with no network and an empty home, so the extensions must be in the work tree
# before it starts; DuckDB's own INSTALL cannot parse the sandbox proxy's URL, so curl downloads.
set -eu
DIR="$(pwd)/.duckdb/extensions"
VERSION=$(uv run --no-sync python -c "import duckdb; print(duckdb.execute('pragma version').fetchone()[0])")
PLATFORM=$(uv run --no-sync python -c "import duckdb; print(duckdb.execute('pragma platform').fetchone()[0])")
DL="$(pwd)/.duckdb/downloads/$VERSION/$PLATFORM"
mkdir -p "$DL"
for EXT in postgres_scanner; do
  FILE="$DL/$EXT.duckdb_extension.gz"
  if [ ! -s "$FILE" ]; then
    curl -sSfL -o "$FILE.part" "http://extensions.duckdb.org/$VERSION/$PLATFORM/$EXT.duckdb_extension.gz"
    mv "$FILE.part" "$FILE"
  fi
  uv run --no-sync python -c "
import duckdb, sys
c = duckdb.connect()
c.execute(\"SET extension_directory='$DIR'\")
c.execute(\"INSTALL '$FILE'\")
c.execute('LOAD $EXT')
"
done
echo "duckdb extensions installed in $DIR for $VERSION $PLATFORM"
