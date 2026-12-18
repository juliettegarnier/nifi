CREATE TYPE status AS ENUM ('active', 'inactive');
CREATE TYPE "MixedCaseStatus" AS ENUM ('open', 'closed');
CREATE SCHEMA outside_search_path;
CREATE TYPE outside_search_path.status AS ENUM ('enabled', 'disabled');

CREATE TABLE person (
    name VARCHAR(255) NOT NULL PRIMARY KEY,
    age INT,
    favorite_color VARCHAR(255),
    dob DATE,
    lastTransactionTime TIMESTAMP WITH TIME ZONE,
    scores INT[],
    tags TEXT[],
    amounts NUMERIC[],
    ids UUID[],
    times TIMESTAMPTZ[],
    blobs BYTEA[],
    statuses status[],
    flags BOOLEAN[],
    counts BIGINT[],
    measurements FLOAT8[],
    dates DATE[],
    clock_times TIME[],
    mixed_case_statuses "MixedCaseStatus"[],
    outside_search_path_statuses outside_search_path.status[]
);
