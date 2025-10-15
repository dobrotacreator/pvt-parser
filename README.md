## Overview

This project downloads the full list of residents of the Hi-Tech Park Minsk website and stores the structured details of every company in a SQLite database.

## Usage

1. Create a virtual environment and install dependencies:
   ```bash
   uv sync
   ```
2. Run the scraper:
   ```bash
   uv run main.py
   ```
3. The script saves (and updates) the data in `residents.db` located in the project root.

### Optional flags

- `--processes` — number of worker processes (default: CPU count minus one).
- `--chunk-size` — how many companies are handed to a process at once.
- `--detail-batch-size` — how many company pages each process fetches asynchronously before parsing.
- `--detail-workers` — per-process HTTP concurrency limit.
- `--db-path` — custom SQLite destination.
- `--log-level` — verbosity level (`INFO`, `DEBUG`, ...).

## Notes

- The scraper follows the "load more" pagination employed by https://www.park.by/residents/ and visits each company page to collect the data contained in the `block-unde` section.
- Company detail pages are fetched in parallel across processes; each process first downloads a configurable batch of pages asynchronously, then parses and returns the results.
- Parsed company data is stored in structured columns (`unp`, `city`, `legal_address`, `phones_json`, `emails_json`, `website`, `founded_year`, `activities_json`, plus the raw `raw_details_json` backup). Adjust `parse_structured_details` if you need more fields.
- If the website structure changes, adjust the parsing logic in `main.py`.
