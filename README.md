# dblog

A plugin that logs entities that implement the Trackable interface to a database.

## Checkpoint rows
A column tracked `onchange` is stored as NULL when it has not changed since the previous row. So that the value of such a
column can always be found within a bounded search, the writer stores a full row at least every
`PluginConfig.CheckpointInterval` (default one hour; a negative value turns it off).

## Tracking modes
An entity is tracked by **polling** (`tracking.ModePoll`: a row every `PollIntervalSeconds`, after a 30 second start delay)
or by **push** (`tracking.ModePush`: a row when the entity says it has changed).

A push-tracked entity implements `tracking.PushTrackable`: dblog hands it a `tracking.ChangeSignal` with
`SetChangeSignal`, and the entity calls `Signal()` after it has applied a change. The signal never blocks and carries no
data; signals that are waiting are coalesced. dblog then waits `PushDebounce` (default 2 seconds, restarted by each
further signal, but never longer than `PushMaxWait`, default 10 seconds in all), reads the entity's `Data()` once, and
writes one row, so changes that arrive close together make one row. Both can be set for all entities in `PluginConfig`
and for one entity in its `tracking.Config`. A first row is written once tracking starts (after the same 30 second start delay as polling), if the entity has data by then. There
is no heartbeat: an entity that says nothing is not written, so a gap in the rows of a push-tracked entity means
"nothing changed", and the run record (`pmaas_run`) says when the server was not running.

## History reads
Entities that implement `HistoryAwareTrackable` are given a read-only history repo (`internal/reader`) that uses its own
pool of four connections, never the writer's. It answers as-of, range (optionally bucketed) and transition queries.

## Useful queries

### Index
The plugin creates tables with the id primary key column, which has an index, and creates an index on the
`lastupdatetime` column, which history queries depend on, when a table has one. It does this for existing tables too.
New columns are added to an existing table as nullable.

To create additional indexes by hand:

```sql
CREATE INDEX
    idx_host_cougar_router_if_pppoe_cl_last_update_time
    ON host_cougar_router_if_pppoe_cl (lastupdatetime)
```

#### TODO List

1. The current implementation works with PostgreSQL.  I'm thinking there could be a plugin (and SPI) that allows
   plugins to contribute a dialect implementation that outputs the SQL required for different operations.
1. Done: Add missing columns to existing tables (as nullable).
1. Add an ability to mark a source field as indexed and have the table create logic create the index.
1. Done: Make it resilient to connection failures.
   1. Detect connection breaks and reconnect.
      1. When the DB went down, we got the following error, and we automatically reconnected when the database
         came online:
         ```
         Error inserting data: unable to begin transaction: dial tcp [::1]:5432: connect: connection refused
         ```
      1. Done: Also make it work for table creation.
      1. Done: See if we can detect a table not found on an insert statement, and
         retry that as well:
         ```
         poller [host_basement_switch_if_1]: Error inserting data: unable to prepare insert statement INSERT INTO host_basement_switch_if_1_bad (Index, Name, PhysicalAddress, IpV4Addresses, BytesIn, BytesOut, PacketsIn, PacketsOut, ErrorsIn, ErrorsOut, DiscardsIn, DiscardsOut, LastUpdateTime) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13);: pq: relation "host_basement_switch_if_1_bad" does not exist
         ```
         The error is a PostgreSQL driver specific error with code 42P01, which is
         specific to a table does not exist: https://www.postgresql.org/docs/current/errcodes-appendix.html#ERRCODES-TABLE
   1. Done: Buffer requests and retry on reconnect.
1. Done: Implement support for log on change fields. 
1. Done: Add some unit tests.  go-sqlmock seems like a good tool for this: 
   https://github.com/DATA-DOG/go-sqlmock
1. Done: Add a status page that shows the number of tracked entities, requests executed
   and other pieces of useful information.