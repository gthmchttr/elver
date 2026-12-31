# elver-connector-openholidays

Reads public and school holidays, mostly of European countries, from
[OpenHolidays](https://www.openholidaysapi.org). It needs no key, and only reads.

```yaml
from: { openholidays: { countries: [DE, CH], from: "2026-01-01", to: "2026-12-31" } }
to:   { duckdb: { path: calendar.db } }
streams: [public, school]
```

| Stream | Columns |
| --- | --- |
| `public`, `school` | `id`, `country`, `start`, `end`, `name`, `type`, `nationwide`, `subdivisions` |
| `countries` | `country`, `name` |
| `subdivisions` | `code`, `country`, `name`: regions of the `countries` in the settings |

All streams are read in full and replace the target.

| Setting | Default | |
| --- | --- | --- |
| `countries` | required | codes of two letters |
| `from` | 1 January of this year | first day |
| `to` | 31 December of next year | last day, at most 1095 days after `from` |
| `language` | `EN` | language of the names; the service decides what it gives where it has none |
| `url` | the public service | the address of a server of your own |
| `allow_http` | `false` | allow `http://` for it |

```sh
cargo test --locked
cargo test --locked -- --ignored   # asks the real service
```
