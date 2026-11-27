# Database migrations

`db/init/*.sql` runs only once, when the Postgres volume is empty. For an existing deployment,
add numbered scripts here (e.g. `004_add_column_x.sql`). Make them idempotent
(`IF NOT EXISTS`, `CREATE OR REPLACE VIEW`) and apply them with:

    docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U eventguard -d eventguard < db/migrations/004_add_column_x.sql

Also copy the change into `db/init/` so a fresh install ends up with the same schema.
Schema-version rules for events are in docs/DATA_CONTRACT.md §5.
