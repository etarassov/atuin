-- Separate SQLite files cannot commit atomically in WAL mode. Advance this
-- generation in every authoritative history transaction so readers can reject
-- a recent-history projection whose commit did not finish or was superseded.
create table if not exists recent_store_generation (
    id integer primary key check (id = 1),
    generation integer not null
);

insert into recent_store_generation (id, generation) values (1, 0);
