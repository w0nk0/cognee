# Quick Start Guide

## 1. Start LLM Servers

```bash
cd ~/cognee-obsidimax
./start_parallel_servers.sh
```

This starts:
- 2x LLM instances on ports 8080, 8081 (round-robin)
- 1x Embedding server on port 8090

Wait for "Server started" messages.

## 2. Run Ingestion

```bash
source .venv/bin/activate
python ingest_dashboard.py
```

### Dashboard Features:
- Progress bar with ETA
- Notes processed per year
- Current note and processing stage
- Error log (last 10 errors)
- Live speed calculation (notes/minute)

### Controls:
- **`[q]` Quit** - Gracefully stop and save progress (resumable later)
- **`[p]` Pause/Resume** - Pause processing temporarily

### Pause/Resume Capability:
Cognee supports **incremental processing** - you can stop at any time and resume later. The pipeline automatically tracks what's been processed and resumes from where it left off. No data is duplicated.

## 3. Build Knowledge Graph

After ingestion completes:

```bash
python cognify.py
```

This runs entity extraction + summarization. Like ingestion, this is also resumable.

## 4. Export & Visualize

```bash
python export_graph.py
```

Then open `visualize.html` in a browser.

---

## Configuration

Edit `.env` for:
- Model selection
- API endpoints
- Database providers

Edit `ingest_dashboard.py` top section for:
- `YEARS_BACK`: How many years to include
- `MAX_NOTES`: Safety limit
- `MIN_CHARS` / `MAX_CHARS`: Note size limits

---

## Troubleshooting

**"Connection refused" errors:**
- Make sure `start_parallel_servers.sh` is running
- Check ports: `curl http://localhost:8080/health`

**Slow processing:**
- Normal: ~1-2 min per note
- Check GPU utilization: `nvidia-smi -l 1`

**"Multiple tool calls" error:**
- Make sure patch is applied: `./patches/apply_local_llm_fix.sh`

**Database locked:**
- Stop all processes using the DB
- Delete lock files: `rm .venv/.../databases/*.lock`
