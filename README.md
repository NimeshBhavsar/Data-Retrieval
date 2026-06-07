# Data-Retrieval

Excel-to-PostgreSQL ingestion and retrieval demo for the `AIR_DB` dataset.

## What’s in the repo

- `ingestion_pipeline.py` — CLI for loading Excel files into PostgreSQL and maintaining a schema registry
- `schema_registry.json` — exported schema metadata
- `data/` — source Excel files
- `chunks/` — prepared JSONL chunks
- `RAG_DEMO.ipynb` — demo notebook for retrieval / RAG workflows
- `vectorizer.ipynb` — notebook for vectorization work

## Data model

The pipeline currently works with three tables:

- `products` (`data/products.xlsx`)
- `retailers` (`data/retailers.xlsx`)
- `sales_panel` (`data/sales_panel.xlsx`)

Foreign keys:

- `sales_panel.sku_id -> products.sku_id`
- `sales_panel.retailer_id -> retailers.retailer_id`

## Requirements

- Python 3.10+
- PostgreSQL running locally on `localhost:5433`
- Database: `AIR_DB`
- User: `postgres`
- Password: `1234`

Install dependencies:

```bash
pip install -r requirements.txt
```

## Usage

### Ingest Excel files

```bash
python ingestion_pipeline.py ingest --dir data/
```

Recreate tables before loading:

```bash
python ingestion_pipeline.py ingest --dir data/ --truncate
```

### Check registered tables

```bash
python ingestion_pipeline.py status
```

### Print schema

```bash
python ingestion_pipeline.py show-schema
```

### Update schema

```bash
python ingestion_pipeline.py update-schema --table TABLE --action ACTION
```

Supported actions:

- `rename-col`
- `add-fk`
- `drop-fk`
- `change-type`

Examples:

```bash
python ingestion_pipeline.py update-schema --table products --action rename-col --old-name sku_id --new-name product_id
python ingestion_pipeline.py update-schema --table sales_panel --action add-fk --from-col sku_id --to-table products --to-col sku_id
```

## Output

Running `ingest` creates or updates:

- PostgreSQL tables for each Excel file
- internal schema registry tables
- `schema_registry.json`

## Notes

- The pipeline infers column types from the Excel data.
- `_id` columns are treated as primary key candidates when values are unique.
- The repo includes notebooks for exploring the dataset and retrieval workflow.
