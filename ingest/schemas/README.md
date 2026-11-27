# CSV schemas (legacy)

Column-description files (`COMMENT ON COLUMN`) now live under:

```
ingest/releases/<survey>/<release>/schemas/
```

Examples:
- `ingest/releases/lsst/dp1/schemas/{Object,DiaObject,SSObject}.csv`
- `ingest/releases/lsst/dp2/schemas/Object.csv`
- `ingest/releases/lsst/dp2/schemas/DiaObject.csv`
- `ingest/releases/lsst/dp2/schemas/DiaSource.csv`
- `ingest/releases/lsst/dp2/schemas/ForcedSourceOnDiaObject.csv`
- `ingest/releases/lsst/dp2/schemas/VisitDetector.csv`
- `ingest/releases/lsst/dp2/schemas/Source.csv`
- `ingest/releases/lsst/dp2/schemas/ShearObject.csv`
- `ingest/releases/lsst/dp2/schemas/IsolatedStarStellarMotions.csv`
- `ingest/releases/lsst/dp2/schemas/ForcedSource.csv`
- `ingest/releases/lsst/dp2/schemas/deep_coadd_input_summary.csv` (no published schema; reconstructed from the DP2 docs)

See `ingest/releases/README.md`.
