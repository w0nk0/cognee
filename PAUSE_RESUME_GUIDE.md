# Pause/Resume Ingestion Guide

## How It Works

Cognee uses **incremental processing** with `incremental_loading: bool = True` (default). This means:

1. **Progress is saved to disk** after each note is processed
2. **Already processed notes are skipped** when restarting
3. **Unfinished tasks are completed** on the next run
4. **No data duplication** - each note is processed only once

## Pausing the Ingestion

### Option 1: Dashboard Pause (Recommended)
Press `[p]` on the dashboard. This will:
- Pause processing immediately
- Keep servers running
- Show "PAUSED" status
- Press `[p]` again to resume

### Option 2: Graceful Quit
Press `[q]` on the dashboard. This will:
- Complete the current note
- Save all progress to the database
- Shutdown the pipeline cleanly
- You can resume later

### Option 3: Keyboard Interrupt
Press Ctrl+C. This will:
- Terminate immediately
- Progress up to last processed note is saved
- May take a few seconds to clean up

## Resuming the Ingestion

### From a Paused State
1. If servers are still running:
   ```bash
   python ingest_dashboard.py
   ```

2. If servers are stopped:
   ```bash
   ./start_parallel_servers.sh
   python ingest_dashboard.py
   ```

The pipeline will automatically:
1. Check what has already been processed
2. Skip notes that are already in the database
3. Resume from the last unprocessed note

## Checking Progress

### Dashboard View
The live dashboard shows:
- Total notes to process
- Notes processed so far
- Current note and stage
- Estimated time remaining

### Database Check (Advanced)
```bash
cd ~/cognee-obsidimax && source .venv/bin/activate && python -c "
import asyncio
from sqlalchemy import create_engine, text
from pathlib import Path

async def check_progress():
    db_path = Path.home() / 'cognee-obsidimax' / '.venv' / 'lib' / 'python3.14' / 'site-packages' / 'cognee' / '.cognee_system' / 'databases' / 'cognee_db.sqlite'
    
    if not db_path.exists():
        print('No database file found - nothing processed yet')
        return
        
    engine = create_engine(f'sqlite:///{db_path}')
    
    with engine.connect() as conn:
        result = conn.execute(text('SELECT name FROM sqlite_master WHERE type=\"table\" AND name=\"documents\"'))
        
        if not result.fetchone():
            print('No documents table - nothing processed yet')
            return
            
        result = conn.execute(text('SELECT COUNT(*) FROM documents'))
        count = result.scalar()
        
        result = conn.execute(text('SELECT * FROM datasets'))
        datasets = result.fetchall()
        
        print(f'Database: {db_path}')
        print(f'Documents processed: {count}')
        print()
        
        if datasets:
            print('Datasets:')
            for row in datasets:
                print(f'  {row[1]} ({row[0]})')

asyncio.run(check_progress())
"
```

## Best Practices

### 1. For Short Breaks
- Use `[p]` to pause
- Leave servers running
- Resume quickly with `[p]`

### 2. For Long Breaks
- Use `[q]` to quit gracefully
- Stop servers with: `pkill -f llama-server`
- Restart later following the resume steps

### 3. Handling Crashes
- If the process crashes unexpectedly
- Restart using `python ingest_dashboard.py`
- Progress will be automatically resumed

## Time Estimates

| Notes to Process | Time (2x Parallel) |
|------------------|-------------------|
| 2,021 (3 years)  | 8-13 hours        |
| 981 (2 years)    | 4-7 hours         |
| 175 (1 year)     | 1-2 hours         |

You can run the ingestion in stages! For example:
1. Run for 4 hours, then quit
2. Resume later for another 4 hours
3. Continue until complete

## Troubleshooting

### No Progress After Resume
- Check servers are running: `curl http://localhost:8080/health`
- Check database file exists
- Try deleting database lock files: `rm .venv/.../databases/*.lock`

### Duplicate Entries
- Incremental loading should prevent duplicates
- If issues occur, run `python -c "import asyncio; import cognee; asyncio.run(cognee.prune.prune_data())"` to clear all data and start fresh
