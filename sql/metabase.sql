-- Runs at each start of BI mode, so it also works on a volume created before Metabase.
\set ON_ERROR_STOP on
\getenv metabase_password METABASE_DB_PASSWORD

SELECT format('CREATE ROLE metabase LOGIN PASSWORD %L', :'metabase_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'metabase') \gexec

SELECT 'CREATE DATABASE metabase OWNER metabase'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'metabase') \gexec
