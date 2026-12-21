# LakeBridge

Metadata-driven warehouse-to-lakehouse migration and reconciliation platform.
Source: PostgreSQL loaded with TPC-H data. Target: Delta Lake (bronze, silver, gold).

Status: Milestone 1 (foundation). Full documentation follows in the final milestone.

## Quick start (Windows PowerShell)

```powershell
docker compose build etl
docker compose up -d postgres
docker compose run --rm etl python scripts/load_tpch.py --scale 0.1
docker compose run --rm etl python -m lakebridge validate
docker compose run --rm etl pytest -q
```
