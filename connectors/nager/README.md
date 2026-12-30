# elver-connector-nager

Reads public holidays from version 4 of the [Nager.Date](https://nagerholidays.com) API. **Beta**:
tested with answers as its documents describe them, not yet on the real service. It needs no key, and
only reads.

**Read its [terms](https://date.nager.at/Legal/TermsOfService) before commercial use.**

```yaml
from: { nager: { countries: [DE, FR], years: [2025, 2026] } }
to:   { duckdb: { path: calendar.db } }
streams: [holidays, countries]
```

| Stream | Columns |
| --- | --- |
| `holidays` | `country`, `date`, `name` (in English), `national`, `subdivisions`, `types` |
| `countries` | `country`, `name`: all that the service knows. The key is `country` |

`subdivisions` and `types` are lists in JSON. `subdivisions` has codes like `DE-BY` if a holiday is not
for the whole country, and is the JSON value `null` otherwise.

Holidays can still change and are few, so both streams are read in full and replace the target.

| Setting | Default | |
| --- | --- | --- |
| `countries` | required | codes of two letters |
| `years` | this year and the next | one request for each country and year |
| `url` | the public service | the address of a server of your own, with `/api/v4` |
| `allow_http` | `false` | allow `http://` for it |

Long weekends are not in the free version 4 of the API.

```sh
cargo test --locked
cargo test --locked -- --ignored   # asks the real service, two requests
```
