# elver-connector-rest

Reads any web API that answers in JSON, from a description in the pipeline file. **Experimental**: the
format of the description may change with a later version. It cannot load data into an API.

```yaml
from:
  rest:
    url: https://api.example.com/v1
    login: { bearer: "${TOKEN}" }
    limit: 60/min
    streams:
      orders:
        path: /orders
        rows: data
        pages: { link: links.next }
        params: { after: "{since}", size: 100 }
        since: { field: id }
        key: id
        columns: [{ id: bigint }, { total: numeric }, { city: { type: text, at: address.city } }]
to: { duckdb: { path: shop.db } }
streams:
  - orders: { read: resume }
```

## Settings

| Setting | Default | |
| --- | --- | --- |
| `url` | required | the address that all paths begin with |
| `login` | | one of `{bearer: …}`, `{basic: {user: …, password: …}}`, `{header: {X-Api-Key: …}}`, `{query: {api_key: …}}` |
| `limit` | | most requests in a time: `5/s`, `60/min`, `1000/h`, `1000/day` |
| `at_once` | `4` | most requests at a time |
| `allow_http` | `false` | allow `http://`, where anybody on the way can read and change the data |
| `streams` | required | what to read, by the name of the stream |

A login goes to the server of `url` and nowhere else. It is never shown.

## A stream

| | |
| --- | --- |
| `path`, `params` | the request, always a GET. `{name}` stands for a value, see below |
| `url` | another address than that of the API |
| `rows` | where the rows are in an answer, like `data.items`. Without it, the answer is the list |
| `layout` | `list` of objects, or `columns`: an object with a list for each column |
| `pages` | how to get the next page, see below. Without it there is one page |
| `columns` | a list, each a name with its type, or with `{type: …, at: path.in.the.row}`, `{type: text, each: name}` or `{type: timestamptz, now: true}` for the time of the read |
| `ignore` | fields that are not loaded. Elver reports all others that are not in `columns` |
| `key` | the columns that identify a row |
| `each` | one request for each value |
| `days`, `since` | what is new, for `read: resume` |

**Columns** are worked out from the rows if there are none in the description. The types are those of
the [JSON connector](../json/README.md). `read: resume` needs them written down, because one run could
otherwise find other types than the last.

**Pages** are one of:

| | |
| --- | --- |
| `{link: links.next}` | the address of the next page is there in the answer |
| `header` | it is in the header `Link` |
| `{token: {at: meta.next, param: cursor}}` | a token is there in the answer, and goes into this parameter |
| `{offset: {param: skip}}` | the number of rows to skip goes into this parameter. An empty page is the last |
| `{number: {param: page, first: 1}}` | the number of the page does. An empty page is the last |

Set the size of a page in `params`. An address on another server and a page that comes twice are
errors. With `offset` and `number`, rows can be missed if others are deleted meanwhile: sort by
something that only grows.

**One request for each value:** `{city}` is each city here, and the column `city` says which.
```yaml
path: /weather/{city}
each: { city: [berlin, rome] }
```
Values can have others of their own: with `each: { city: { berlin: { lat: 52.5, lon: 13.4 } } }`,
`{lat}` and `{lon}` can be used too. With several names, every combination is asked for.

## Reading what is new

**`since`** is for a value that only grows. `{since}` in `params` is the highest one loaded so far. The
first request goes without that parameter.
- An id is best. If the server gives rows an id before they can be seen, one that is seen late is missed.
- For a time, use `write: merge` and a `key`, because several rows can have the same one. The server must
  include the rows of that very time.
- Each run reads everything that is new in one step.

**`days`** is for rows that belong to a day:
```yaml
params: { start: "{from}", end: "{to}" }
days: { field: date, from: 2024-01-01, span: 31, delay: 2, again: 7 }
```

| | Default | |
| --- | --- | --- |
| `field` | required | where the day or the time is in a row |
| `from`, `to` | `from` is required | the first and the last day. Without `to`, up to now |
| `span` | `366` | most days in a request |
| `delay` | `1` | a day is read once it is over for this many days, in UTC |
| `again` | `0` | with `write: merge`, this many days before the last run are read again, for corrections |

The place is kept for each value of `each`, so one that is added later gets all days since `from`. A
`from` that is moved back does not load earlier days into a target that is there already.

## Limits

- A read is fetched into a temporary file first, so it needs that much space, and the first row comes late.
- An answer has at most 1 GB.
- No OAuth, no POST, no answers other than JSON, and no exports that are made as a job.

```sh
cargo test --locked
```
