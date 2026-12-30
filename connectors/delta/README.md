# elver-connector-delta

Reads and writes Delta Lake tables, on this machine and in object stores.

```yaml
from: { postgres: { url: "${PG_URL}" } }
to:   { delta: { path: s3://acme-lake/sales } }
streams: [{ orders: { write: merge, key: id } }]
```

`path` is a folder, in which each stream is a table in a folder with its name. If `path` is a table
itself, it is that one. For object stores, see
[`storage`](../../docs/pipeline-file.md#storage-files-in-object-stores-and-on-the-web).

## Writing

| Setting | Default | |
| --- | --- | --- |
| `path` | required | see above |
| `compression` | `zstd` | of the data files; or `snappy`, `gzip`, `lz4`, `none` |
| `partition_by` | | columns that divide the files of a new table; one that exists keeps its own |
| `max_file_rows` | | begin a new file after this many rows |
| `max_file_size` | `256MB` | begin a new file at about this size |

- **Append** adds files. **Replace** also removes all others from the table, whose older versions stay
  readable. **Merge** marks the old rows as deleted in deletion vectors and adds the new ones. Deletes
  of change capture work in the same way.
- Every commit holds its receipt, as domain metadata `elver.<pipeline>`. So a run that is killed at any
  moment has either committed or not, and the next one knows.
- Other programs may write to the table at the same time. If one commits first, an append is tried
  again, and a merge or a replace works out again which rows it takes the place of. If the columns or
  settings of the table changed meanwhile, or others were faster 100 times in a row, the load fails and
  is tried from the start.
- A merge reads only the columns of the key from the table, and only of files and row groups whose
  statistics allow a match. It is fastest if the files are divided or sorted by something in the key.
- The keys of a merge stay in memory until its commit.
- New columns and nulls are allowed in the commit that needs them. The type of a column never changes.
- Every 10 versions, or as often as `delta.checkpointInterval` says, a checkpoint is written. Files that
  are no longer used stay until another program runs `VACUUM`, also those of a run that was killed.

New tables need reader version 3 and writer version 7, with deletion vectors and domain metadata, and
column mapping if a name has a blank or one of `,;{}()=`.

### What is refused

| The table has | |
| --- | --- |
| no `domainMetadata` | `ALTER TABLE t SET TBLPROPERTIES ('delta.feature.domainMetadata' = 'supported')` in Spark turns it on |
| no deletion vectors | needed to merge; `'delta.enableDeletionVectors' = 'true'` turns them on |
| a Change Data Feed | no merge, as the library cannot write down what it changes |
| `delta.appendOnly` | no merge and no replace |
| constraints, generated or numbered columns | nothing is loaded, as nobody would check or fill them |
| a default for a column that the load lacks | the same |
| any feature the library cannot write | the same |

### Types

| Elver | Delta |
| --- | --- |
| `bool`, `smallint`, `int`, `bigint`, `real`, `double`, `text`, `binary`, `date` | the same |
| `decimal` | the same; more than 38 digits are refused |
| `timestamptz`, `timestamp` | `timestamp`, `timestamp_ntz` |
| `numeric`, `time`, `uuid`, `json` | `string`; the metadata `elver.type` of the column remembers which |

## Reading

| Setting | Default | |
| --- | --- | --- |
| `path` | required | see above |
| `key` | | the columns that identify a row, for all streams or for each: `key: { orders: id }` |

A read is of one version of the table, by several lanes. With a cursor, files and row groups outside
the window are skipped by their statistics. If rows are gone because of a `VACUUM` during the read, it
fails and starts again.

`read: resume` continues after the version of the last load:

- With a Change Data Feed (`delta.enableChangeDataFeed`) and `key`, it loads inserts, updates and
  deletes, each as one row; an update that changes the key also deletes the old one. One lane reads
  them.
- Otherwise it loads the rows that were added. `OPTIMIZE` is not a change. If rows were updated or
  deleted, it stops with "read in full again", because it cannot tell which.
- It stops in the same way if the versions since then are no longer there, or if the table was made
  again.

Structs, lists and maps are loaded as `json`, and `byte` as `smallint`. Columns of type `void`,
`interval` or `variant` are refused. There is no `where` yet.
