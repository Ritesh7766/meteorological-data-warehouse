# Concurrent API Requests

Synchronous requests wait for each response before sending the next request. Asynchronous requests overlap network waiting time, reducing total ingestion time.

![Synchronous vs asynchronous requests](async_requests.svg)

The Open-Meteo client uses:

- **`httpx.AsyncClient`** — shared HTTP client with connection pooling.
- **`asyncio.gather()`** — schedules requests concurrently.
- **`asyncio.Semaphore(10)`** — limits concurrent request tasks to 10.
- **Batching** — up to 20 locations per forecast request; geocoding uses one request per unique city.
- **Retries** — exponential backoff with jitter and support for numeric `Retry-After` headers.

Expected request failures are logged and skipped. Unexpected errors propagate.

The illustration uses example timings, not benchmark results.

[Implementation](../open_meteo/client.py) · [Synchronous experiment](synchronous_requests.ipynb)
