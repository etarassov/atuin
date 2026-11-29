create table if not exists history (
    id text primary key,
    timestamp integer not null,
    duration integer not null,
    exit integer not null,
    command text not null,
    cwd text not null,
    session text not null,
    hostname text not null,
    deleted_at integer,
    author text,
    intent text,
    shell text,
    author_kind integer,
    unique(timestamp, cwd, command)
);

create index if not exists idx_history_active_timestamp on history(timestamp)
where deleted_at is null;
create index if not exists idx_history_command_timestamp on history(command, timestamp);
create index if not exists idx_history_session_timestamp on history(session, timestamp)
where deleted_at is null;
create index if not exists idx_history_cwd_timestamp on history(cwd, timestamp)
where deleted_at is null;

create table if not exists recent_store_state (
    id integer primary key check (id = 1),
    generation integer not null,
    ready integer not null
);

insert into recent_store_state (id, generation, ready) values (1, -1, 0);
