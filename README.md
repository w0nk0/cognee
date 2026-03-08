# Cognee ObsidiMax Launcher

Minimal launcher/UI around Cognee ingestion + cognify for large Obsidian vaults.

## Run

1. Start model servers:
   - `./start_parallel_servers.sh` (recommended)
   - or `./start_servers.sh`
2. Start GUI launcher:
   - `uv run python run_all.py --app-port 5000 --fallback-port 8088`
3. Open `http://localhost:5000` (or fallback `:8088`).

Notes:
- HTTP request logs are off by default. Enable with `--http-request-logs`.
- Stop model servers with `./stop-servers.sh`.

## Required upstream Cognee patch

For unattended long runs, apply the summarize resilience patch (skip per-chunk summary failures instead of aborting full cognify):

- Upstream PR: `https://github.com/topoteretes/cognee/pull/2297`

If your installed Cognee does not include that PR yet, reapply local patch:

- `./scripts/reapply_cognee_summarize_patch.sh`

This patches `cognee/tasks/summarization/summarize_text.py` in `.venv` to tolerate oversized/failed chunk summaries.
