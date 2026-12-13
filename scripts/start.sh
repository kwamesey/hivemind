#!/usr/bin/env bash
# Starts Hivemind: Redis + MariaDB (Docker), the API, and N workers.
# On Ctrl+C it stops the API and workers, then prints an AI failure report.
# Usage: ./scripts/start.sh 
[--fresh] [num_workers]   (default 4)
# The Docker containers keep running after exit; stop them with: docker compose stop

set -e                                   # stop the script if any setup command fails

cd "$(dirname "$0")/.."                  # always run from the repo root

if [ "$1" = "--fresh" ]; then            # optional clean slate
  echo "Fresh start: deleting containers and data..."
  docker compose down -v
  shift                                  # drop --fresh so $1 is the worker count again
fi
NUM_WORKERS=${1:-4}                      # first argument, or 4 if none given



# Activate the virtual environment (Windows Git Bash or macOS/Linux)
if [ -f .venv/Scripts/activate ]; then
  source .venv/Scripts/activate
else
  source .venv/bin/activate
fi

echo "Starting Redis and MariaDB..."
docker compose up -d

echo "Waiting for MariaDB to be ready..."
for i in {1..30}; do
  if docker compose exec -T mysql mariadb-admin ping -uroot -phivemind --silent >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

PIDS=()                                  # remember every process we start

echo "Starting API on http://127.0.0.1:8000"
uvicorn app.main:app &
PIDS+=($!)

echo "Starting $NUM_WORKERS workers..."
for i in $(seq 1 "$NUM_WORKERS"); do
  python app/worker.py &
  PIDS+=($!)
done

# On Ctrl+C: stop everything this script started, then report on failed jobs
cleanup() {
  trap - INT TERM                        # ignore a second Ctrl+C while cleaning up
  echo ""
  echo "Stopping API and workers..."
  kill "${PIDS[@]}" 2>/dev/null
  wait 2>/dev/null                       # let them finish shutting down

  echo ""
  echo "===== Failure report ====="
  python scripts/summarizer.py || echo "Summarizer could not run."
  exit 0
}
trap cleanup INT TERM

echo "Hivemind is running. Docs: http://127.0.0.1:8000/docs  (Ctrl+C to stop)"
wait                                     # keep the script alive until Ctrl+C