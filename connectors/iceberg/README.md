# elver-connector-iceberg

Reads and writes Apache Iceberg tables of a REST catalog, such as Polaris, Lakekeeper, Nessie or Unity
Catalog. Their files are on this machine or in object stores. **Beta**: it is tested with the test
catalog of Apache Iceberg, and not yet with these.

```yaml
from: { postgres: { url: "${PG_URL}" } }
to:
  iceberg:
    catalog: https://catalog.example.com/api/catalog
    warehouse: lake
    namespace: sales
    client_id: elver
    client_secret: "${CATALOG_SECRET}"
streams: [{ orders: { write: merge, key: id } }]
```

A stream `orders` is the table `orders` in the namespace of the setting `namespace`, and `raw.orders` the
one in `raw`, whatever the setting says. Namespaces within others are written with dots: in
`sales.raw.orders` the first dot ends the namespace, so set `namespace: sales.raw` for this one.

## The catalog

| Setting | Default | |
| --- | --- | --- |
| `catalog` | required | address of the catalog, with or without `/v1` |
| `warehouse` | | which of its warehouses, if it has several |
| `namespace` | | of streams that have none |
| `token` | | a bearer token |
| `client_id`, `client_secret` | | get tokens by OAuth instead, and new ones before they end |
| `scope` | `catalog` | what these tokens are for, like `PRINCIPAL_ROLE:ALL` in Polaris |
| `token_url` | the catalog's | the address that gives them out |
| `allow_http` | `false` | allow `http://`, where anybody on the way can read the login |

If the catalog hands out credentials for the files of a table, they are used, and renewed before they
end. It can do so for S3 and compatible stores and for Azure. Otherwise the login comes from
[`storage`](../../docs/pipeline-file.md#storage-files-in-object-stores-and-on-the-web), as for other files. An
`endpoint` or `region` there comes before that of the catalog.

Not supported are catalogs that want requests signed for AWS (Glue, S3 Tables), catalogs that sign each
request for a file, and tokens for Google Cloud Storage from the catalog.

## Writing

| Setting | Default | |
| --- | --- | --- |
| `compression` | `zstd` | of the data files; or `snappy`, `gzip`, `lz4`, `none` |
| `partition_by` | | how to divide the files of a new table; one that exists keeps its own |
| `max_file_rows` | | begin a new file after this many rows |
| `max_file_size` | `256MB` | begin a new file at about this size |

`partition_by` is a column, or `year(c)`, `month(c)`, `day(c)`, `hour(c)`, `bucket(16, c)` or
`truncate(4, c)`, or a list of them: `partition_by: [day(created), "bucket(16, id)"]`.

- Namespaces and tables that are missing are made. New tables have version 2 of the format.
- **Append** adds files. **Replace** also removes all others from the table, whose older snapshots stay
  readable. **Merge** marks the old rows as deleted in files of positions and adds the new ones. Deletes
  of change capture work in the same way.
- Every commit holds its receipt, as the table property `elver.<pipeline>`. So a run that is killed at
  any moment has either committed or not, and the next one knows.
- Each table is committed by itself.
- Other programs may write to the table at the same time. If one commits first, an append is tried
  again, and a merge or a replace works out again which rows it takes the place of. If the columns or
  the partitions of the table changed meanwhile, or others were faster 100 times in a row, the load
  fails and is tried from the start.
- A merge reads only the columns of the key from the table, and only of files and row groups whose
  statistics allow a match. It is fastest if the files are divided or sorted by something in the key.
- The keys of a merge stay in memory until its commit.
- New columns, nulls and wider types are allowed in the commit that needs them: `int` becomes `bigint`,
  `real` becomes `double`, and a `decimal` gets more digits before the point. Other types do not
  change.
- Snapshots do not expire, and small files are not joined, until another program does it. The same is
  true for the files of a run that was killed.
- Chunks and locks are in `.elver` in the folder of the table.

### What is refused

| | |
| --- | --- |
| a table of version 1 | `ALTER TABLE t SET TBLPROPERTIES ('format-version' = '2')` in Spark changes that |
| a merge into a table of version 3 | it needs deletion vectors, which are not written; append and replace work |
| a `partition_by` that is not the one of the table | leave it out |
| a default for a column that the load lacks | nobody would fill it |
| a null for an identifier field | they cannot have one |
| encrypted tables | |

### Types

| Elver | Iceberg |
| --- | --- |
| `bool`, `int`, `bigint`, `real`, `double`, `text`, `binary`, `date`, `time`, `uuid` | the same |
| `smallint` | `int` |
| `decimal` | the same; more than 38 digits are refused |
| `timestamptz`, `timestamp` | the same, in microseconds |
| `numeric`, `json` | `string`; the table property `elver-type.<id of the column>` remembers which |

## Reading

| Setting | Default | |
| --- | --- | --- |
| `key` | the identifier fields | the columns that identify a row, for all streams or for each: `key: { orders: id }` |

Without `namespace`, the tables of all namespaces are found. A table with a column that cannot be read
stops this, so set `namespace` if the catalog has one.

A read is of one snapshot, by several lanes. Deleted rows are left out, whether by position, by deletion
vector or by equality. With a cursor, files and row groups outside the window are skipped by their
statistics. If files are gone because the snapshot expired during the read, it fails and starts again.

`read: resume` continues after the snapshot of the last load. It loads the rows that later ones
added, and rows that another program only moved to other files are not among them. It stops with "read
in full again" if rows were changed or deleted, if snapshots expired that were not loaded yet, or if the
table went back to an older snapshot or was made again.

Structs, lists and maps are loaded as `json`. Refused are data files in Avro or ORC, version 4 of the
format, columns of other types such as `variant` or `geometry`, and rows from before a column with a
default was added. There is no `where` yet.
