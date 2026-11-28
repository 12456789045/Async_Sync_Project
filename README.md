# Async Sync Data Hub

A practical Python project demonstrating synchronous and asynchronous programming together.

It fetches users, posts, and comments from the public JSONPlaceholder API, normalizes the data,
tracks metrics, and saves a JSON report.

## Features

- Async HTTP requests with `httpx.AsyncClient`
- `async def`, `await`, `asyncio.run()`, and `asyncio.sleep()`
- `asyncio.create_task()` and `asyncio.as_completed()`
- `asyncio.wait()` for inspecting task completion
- `asyncio.gather()` for concurrent report checks
- `asyncio.TaskGroup()` for structured task lifecycle management
- `asyncio.Semaphore()` to limit concurrent requests
- `asyncio.Queue()` for producer-consumer processing
- `asyncio.Lock()` for safe shared statistics updates
- `asyncio.to_thread()` for synchronous transformations and blocking file writes
- Ordinary synchronous functions for normalization, JSON serialization, and CLI parsing
- Retry handling and HTTP error handling

## Requirements

- Python 3.11 or newer (TaskGroup is used)
- Internet connection

## Setup

### Windows PowerShell

```powershell
py -3.11 -m venv .venv
.venv\\Scripts\\Activate.ps1
pip install -r requirements.txt
python -m async_hub.main
```

### macOS / Linux

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m async_hub.main
```

## Run with custom settings

```bash
python -m async_hub.main --concurrency 2 --output output/my_report.json
```

The program writes a JSON report to `output/report.json` by default.

## Project structure

```text
async_sync_real_world_project/
├── async_hub/
│   ├── __init__.py
│   ├── main.py
│   ├── pipeline.py
│   └── sync_utils.py
├── output/                 # created at runtime
├── requirements.txt
└── README.md
```

## How the concepts are used

| Concept               | Where it appears           | Why                                    |
| --------------------- | -------------------------- | -------------------------------------- |
| `async def` / `await` | `pipeline.py`              | Define and coordinate async operations |
| `asyncio.run()`       | `main.py`                  | Start the event loop                   |
| `asyncio.sleep()`     | retry and report checks    | Yield without blocking                 |
| `create_task()`       | `producer()`               | Schedule endpoint fetches              |
| `as_completed()`      | `producer()`               | Handle endpoint results as they finish |
| `wait()`              | `producer()`               | Inspect completed/pending task sets    |
| `TaskGroup()`         | `run()`                    | Manage producer and consumer lifecycle |
| `gather()`            | `run()`                    | Run independent report checks together |
| `Semaphore()`         | `fetch_endpoint()`         | Limit concurrent HTTP requests         |
| `Queue()`             | producer and consumer      | Pass fetched batches to processing     |
| `Lock()`              | stats updates              | Protect shared counters                |
| `to_thread()`         | `consumer()` and `run()`   | Offload synchronous work               |
| Normal `def`          | `sync_utils.py`, `main.py` | Synchronous processing and CLI         |

## Notes

- This is an educational project using JSONPlaceholder test data, not a production data service.
- `asyncio.wait()` does not cancel pending tasks automatically.
- `asyncio.gather()` returns results in input order; `as_completed()` yields them in completion order.
- Async improves concurrency for I/O-bound work; it does not automatically speed up CPU-heavy Python code.
- In Jupyter, use `await async_main(args)` rather than calling `asyncio.run()` inside an already-running event loop.
