DGP1.eyJ2IjoxLCJyIjoiMjMyMDE2IiwibiI6IlByaXlhbmthIFNhbnRvc2ggQ2hhdmFuIiwicyI6MTc5NzIyNzQ0OTYzOCwiYSI6eyJhMSI6IjI3MjIxNSIsImEyIjoiNjE3MjQuMTMiLCJhMyI6IjI0IiwiYTQiOiI0Mi4xMCIsImE1IjoiTUgyNjg3LTEsTUgzNjU2LTIsTUg3MTYyLTIsTUgzMzQwLTMiLCJhNiI6IjYxNzMwLjMxIiwiYTciOiIyMSJ9LCJ0Ijp7ImExIjpbNzM4NjM3Miw3Mzg2MzcyXSwiYTIiOls3Mzk3MDMyLDczOTcwMzJdLCJhMyI6Wzc0MDUzNDQsNzQwNTM0NF0sImE0IjpbNzQxNzY0OSw3NDE3NjQ5XSwiYTUiOls3NDI2Njc1LDc0MjY2NzVdLCJhNiI6Wzc0NDE4ODIsNzQ0MTg4Ml0sImE3IjpbNzQ1MTM5NCw3NDUxMzk0XX0sImNyIjo2NjExNzUwLCJnIjo3NTA0MzE4fQ.1y8tvnb

# Night Shift Handover — NOC Operations Console (Java 17)

Zero-dependency Java 17 streaming pipeline, anomaly detector, JSON API (`"handover_ref": "NOC-5845"`), and operations console for the 480-cell / 48-hour KPI feed.

## How to Run

Place `kpi_5min.csv`, `cells.csv`, `maintenance.csv`, and (for the 1:30 change request) `kpi_late.csv` in `data/`.

1. **Compile:**
   ```powershell
   javac -d out src/noc/*.java
   ```
2. **Run unit tests (R1-R7 + incremental late feed + `NOC-5845` API contract):**
   ```powershell
   java -cp out noc.Tests
   ```
3. **Run pipeline & start the Operations Console (no login):**
   ```powershell
   java -cp out noc.Main --data data --workers 4 --serve --port 8090
   ```
   Then open `http://127.0.0.1:8090` in a browser. (`Main` automatically applies `data/kpi_late.csv` incrementally via `Pipeline.applyLateFeed` without re-reading `kpi_5min.csv`, and uses `Config.INCIDENT_MIN_CONSECUTIVE = 3`.)
4. **Run the 1- vs 4-worker streaming benchmark:**
   ```powershell
   java -cp out noc.Main --data data --benchmark
   ```
5. **Optional streaming CSV audit:**
   ```powershell
   java -cp out noc.Audit --data data
   ```

## Data Dictionary Findings

- **PRB utilisation vendor mismatch (`prb_util`):**
  - **Dictionary claim:** *"ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."*
  - **Observed in `kpi_5min.csv` (across all 277,564 rows):**
    - `ALPHA`: `min=0.0000`, `max=99.5000`, `raw_mean=42.1061` (percentage `0..100`)
    - `BRAVO`: `min=0.0000`, `max=99.5000`, `raw_mean=42.1052` (percentage `0..100`)
    - `CHARLIE`: `min=0.0000`, `max=0.9950`, `raw_mean=0.4204` (`0..1` ratio)
  - **Fix:** `Config.PRB_RATIO_VENDORS` normalizes `CHARLIE` (`* 100.0`) rather than `BRAVO`.

## Benchmark (1 vs 4 Workers)

Measured with `java -cp out noc.Main --data data --benchmark` on 277,564 streamed CSV rows (after one JVM warmup pass):

- **1 worker:** `1,800 ms` (`154,202 rows/sec`, `272,215` clean readings)
- **4 workers:** `839 ms` (`330,827 rows/sec`, `272,215` clean readings)

## Architecture (10-Minute Walkthrough)

- **`src/noc/Config.java`:** Single place for all rules (`R1`–`R7`), `PRB_RATIO_VENDORS`, sleeping-cell thresholds, and `HANDOVER_REF = "NOC-5845"` so live change requests only require updating parameters and re-running.
- **`src/noc/Pipeline.java`:** Streams `kpi_5min.csv` line-by-line via `BufferedReader` (never loads the CSV into memory) and dispatches 128-line batches into `N` bounded `ArrayBlockingQueue`s sharded by `site_id` hash. Because `R3` (traffic), `R4`/`R5` (consecutive down runs & site overlap merging), and `R6` (maintenance window check) only depend on a site's 3 cells, each worker processes its sites independently with zero locking.
- **`src/noc/SleepingCellDetector.java`:** Compares each Day 2 interval (`288..575`) against the same time-of-day on Day 1 (`0..287`). Flags active cells with sustained `avail_sec > 0`, `0` traffic, and `0` RRC users during hours that carried traffic on Day 1 (filtering out cells normally quiet at night).
- **`src/noc/Server.java` + `src/noc/Json.java`:** Built-in JDK `HttpServer` serving static UI assets (`web/`) and `/api/*` JSON endpoints, all wrapped by `Json.apiDocument(...)` to guarantee `"handover_ref": "NOC-5845"`.

## Trade-offs & What Was Cut

- **Zero-dependency JDK 17 (`HttpServer` + vanilla JS/Canvas) instead of Spring Boot + React:** Eliminates Maven/npm build setup and external runtime dependencies so the project compiles and runs directly with `javac` + `java`.
- **Fixed 576-slot per-cell state instead of an external database:** Keeps only deduplicated state for the 480 cells (`~272k` slots) in memory after streaming, cutting out SQL/ORM boilerplate while remaining fast to recompute on change requests.
- **No dynamic live-tailing reload endpoint:** The pipeline processes the 48-hour CSV batch at startup in `< 1s`; re-running after a config or CSV change is a single command restart.
