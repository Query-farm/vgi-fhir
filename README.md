<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query HL7 FHIR R4 Resources as Tables in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-fhir/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-fhir/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-fhir/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-fhir?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/fhir/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="License: MIT"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-fhir</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

A [VGI](https://query.farm) worker, written in **Go**, that queries
**HL7 FHIR** REST servers and returns resources to DuckDB/SQL as rows. FHIR is
plain REST/JSON, so the worker uses only the Go standard library
(`net/http` + `encoding/json`) for transport; no FHIR SDK is required.
Multi-page searchset `Bundle`s are followed automatically via their
`link[].relation == "next"` links, up to a bounded `max_results`.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/fhir/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'fhir' AS fhir (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-fhir'
);

-- List the curated public FHIR R4 test servers and whether each needs
-- authentication.
SELECT name, base_url, requires_auth
FROM fhir.main.fhir_servers
ORDER BY name;

-- List Patients with their core demographic fields flattened into columns.
SELECT id, family, given, gender, birth_date
FROM fhir.main.fhir_patients('https://r4.smarthealthit.org')
LIMIT 20;

-- List numeric Observations with their code, value, and unit.
SELECT code, code_display, value, unit
FROM fhir.main.fhir_observations('https://r4.smarthealthit.org')
WHERE value IS NOT NULL
LIMIT 20;
```

## Documentation

- **[Orchard: Query HL7 FHIR R4 Resources as Tables](https://query.farm/products/orchard/connectors/fhir/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/fhir/#catalog): the full list of functions and tables with their arguments and columns.
- [Executed notebooks](notebooks/README.md): worked analyses using the published worker.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make build        # builds vgi-fhir-worker + mockserver
make test-unit    # Go unit/integration tests (in-process httptest FHIR server)
make test-sql     # haybarn SQL end-to-end against a local mock FHIR server
make test         # both
```

## License

MIT, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
