CREATE TABLE users (
    id UUID PRIMARY KEY,
    email TEXT NOT NULL,
    username TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE projects (
    id UUID PRIMARY KEY,
    owner_id UUID REFERENCES users(id),
    name TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE tasks (
    id UUID PRIMARY KEY,
    project_id UUID REFERENCES projects(id),
    title TEXT,
    tags TEXT[],
    metadata JSONB,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE activity_logs (
    id BIGSERIAL PRIMARY KEY,
    user_id UUID REFERENCES users(id),
    action TEXT,
    created_at TIMESTAMP NOT NULL
);

CREATE TABLE bookings (
    id UUID PRIMARY KEY,
    room_id INT,
    period TSRANGE
);

CREATE TABLE word_definitions (
    word TEXT PRIMARY KEY,
    definition TEXT
);

-----------------------------------------

EXPLAIN ANALYZE
select * 
from users 
where 1=1 
and email = 'mcdonaldbryan@example.net'

select count(*)
from users;

select count(*) 
from projects;

--drop index idx_users_email_btree

-- B-Tree
CREATE INDEX idx_users_email_btree ON users(email);

-- Hash
CREATE INDEX idx_users_email_hash ON users USING HASH (email);

-- GIN for arrays
CREATE INDEX idx_tasks_tags_gin
ON tasks USING GIN (tags);

-- GIN for JSONB
CREATE INDEX idx_tasks_metadata_gin
ON tasks USING GIN (metadata);

CREATE INDEX idx_logs_created_at_brin
ON activity_logs USING BRIN (created_at);

CREATE INDEX idx_bookings_period_gist
ON bookings USING GIST (period);

CREATE INDEX idx_dictionary_word_spgist
ON word_definitions USING SPGIST (word);

-----------------------------------------

SELECT
    t.relname AS table_name,
    i.relname AS index_name,
    am.amname AS index_type,
    ix.indisunique AS is_unique,
    ix.indisprimary AS is_primary,
    pg_get_indexdef(i.oid) AS index_definition,
    pg_get_expr(ix.indpred, ix.indrelid) AS partial_condition
FROM pg_class t
JOIN pg_index ix ON t.oid = ix.indrelid
JOIN pg_class i ON i.oid = ix.indexrelid
JOIN pg_am am ON i.relam = am.oid
JOIN pg_namespace n ON n.oid = t.relnamespace
WHERE t.relname in ('users', 'tasks', 'activity_logs', 'bookings', 'word_definitions')