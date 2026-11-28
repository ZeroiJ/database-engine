#!/usr/bin/env bash
set -euo pipefail

DB_PATH="${1:-/tmp/rustdb_demo.db}"
if [[ "$DB_PATH" == *.db ]]; then
  WAL_PATH="${DB_PATH%.db}.wal"
elif [[ "$DB_PATH" == *.json ]]; then
  WAL_PATH="${DB_PATH%.json}.wal"
else
  WAL_PATH="${DB_PATH}.wal"
fi

rm -f "$DB_PATH" "$WAL_PATH"

echo "Building rustdb..."
cargo build --quiet --bin rustdb
BIN="./target/debug/rustdb"

echo
echo "=== rustdb Human Demo ($DB_PATH) ==="
echo

run_sql() {
  local sql="$1"
  echo "> $sql"
  "$BIN" "$DB_PATH" --query "$sql"
  echo
}

run_sql "CREATE TABLE users (id INT, name TEXT, role TEXT, age INT)"
run_sql "INSERT INTO users VALUES (1, 'alice', 'engineer', 30)"
run_sql "INSERT INTO users VALUES (2, 'bob', 'designer', 25)"
run_sql "INSERT INTO users VALUES (3, 'carol', 'engineer', 34)"
run_sql "INSERT INTO users VALUES (4, 'dave', 'intern', 21)"

run_sql "CREATE INDEX idx_role ON users (role)"
run_sql "EXPLAIN SELECT * FROM users WHERE role = 'engineer'"
run_sql "SELECT * FROM users WHERE role = 'engineer' ORDER BY age DESC"

run_sql "UPDATE users SET age = 31 WHERE name = 'alice'"
run_sql "DELETE FROM users WHERE id = 4"
run_sql "SELECT * FROM users ORDER BY id ASC"

echo "> REPL inspection (.tables / .schema users / .indexes / .stats / .dump)"
printf ".tables\n.schema users\n.indexes\n.stats\n.dump\n.exit\n" | "$BIN" "$DB_PATH"

echo
echo "Demo database preserved at: $DB_PATH"
echo "Explore interactively with: cargo run --bin rustdb -- $DB_PATH"
