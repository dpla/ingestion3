# Smithsonian Ingest Runbook

**Placeholder runbook.** Full guide: [README_SMITHSONIAN.md](../docs/ingestion/README_SMITHSONIAN.md)

## Summary

Smithsonian is file-based. Data comes from S3 (`dpla-hub-si`). Preprocessing is required: download, recompress gzip files, run xmll. The orchestrator handles preprocessing for automated runs. For manual runs, use `fix-si.sh`.

For a normal run, use the launcher, which does every step below on EC2 and always harvests the delivery it prepared: `./venv/bin/python ingest_pipeline_python/special_cases/smithsonian/launch_smithsonian.py`

## Key scripts

1. **Download** — From `s3://dpla-hub-si/` to `$DPLA_DATA/smithsonian/originalRecords/`
2. **Preprocess** — `./scripts/harvest/fix-si.sh <folder>`
3. **Harvest** — set `smithsonian.harvest.endpoint` in i3.conf to that folder (only needed when running by hand), then `./scripts/harvest.sh smithsonian`
4. **Pipeline** — `./scripts/ingest.sh smithsonian --skip-harvest`

## Note

The orchestrator's `_preprocess_smithsonian()` handles preprocessing for scheduled runs. For manual runs, follow [README_SMITHSONIAN.md](../docs/ingestion/README_SMITHSONIAN.md) for recompress and xmll steps, or use `fix-si.sh` where applicable.

## References

- [README_SMITHSONIAN.md](../docs/ingestion/README_SMITHSONIAN.md) — Preprocessing details (recompress, xmll)
- [scripts/SCRIPTS.md](../scripts/SCRIPTS.md) — fix-si.sh, harvest.sh
