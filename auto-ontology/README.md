# Nvidia - Auto Ontology

- Setup

```bash
git clone https://github.com/NVIDIA/auto-ontology.git source/auto-ontology
cd source/auto-ontology

# apply patch add EMBED_DIMENSIONS
git apply --check auto-ontology/changes.patch
git apply auto-ontology/changes.patch

# prepare data
docker compose up -d postgres
POSTGRES_USER=postgres POSTGRES_PASSWORD=pwd uv run python -m dev_tools.fixtures.seed_fixtures

# edit .env from .env.example
# CONNECTION_STRINGS=postgresql://postgres:pwd@postgres:5432/pagila

docker compose build --no-cache auto-ontology-migrate
docker compose up -d
```

- Models in `.env`
  - `DEFAULT_MODELS_MODEL`
  - `REASONING_MODEL`
  - `NON_REASONING_MODEL`
  - `EMBED_MODEL`
  - `RERANK_MODEL`

- UI
  - main page : `http://localhost:3000`
  - database page (pgadim): `http://localhost:3000`
