# elver-connector-frankfurter

Reads exchange rates of central banks from [Frankfurter](https://frankfurter.dev). **Beta**: tested with
answers as its documents describe them, not yet on the real service. It needs no key, and only reads.

```yaml
from: { frankfurter: { base: EUR, currencies: [USD, GBP], from: 2020-01-01 } }
to:   { postgres: { url: "${PG_URL}" } }
streams:
  - rates: { read: resume, write: merge }
```

| Stream | Columns | Key |
| --- | --- | --- |
| `rates` | `date`, `base`, `currency`, `rate` | `date`, `base`, `currency` |
| `currencies` | `currency`, `iso_numeric`, `name`, `symbol`, `subunit_to_unit`, `type`, `start_date`, `end_date` | `currency` |

- `rate` is `numeric`, with exactly the digits that the service sends. One `base` is `rate` of `currency`.
- On days without rates, such as most weekends and holidays, there are no rows.
- Without `currencies` you get all of them, also `base` itself with the rate 1.

## Settings

| Setting | Default | |
| --- | --- | --- |
| `from` | required | the first day |
| `to` | | the last day. Without it, up to now |
| `base` | `EUR` | the currency that the others are compared with |
| `currencies` | all | only these |
| `providers` | all | only the rates of these banks, like `[ecb]`. Their own terms then apply |
| `delay` | `2` | days until the rates of a day count as complete |
| `again` | `7` | with `write: merge`, days before the last run to read again |
| `url` | the public service | the address of a server of your own, with `/v2` |
| `allow_http` | `false` | allow `http://` for it |

Some banks publish late or correct a rate. `write: merge` picks that up for `again` days. With
`write: append`, a rate that comes later than `delay` is missed.

A currency that you add later gets its history from `from` on. Changing from a list to all currencies
works only with `write: merge`, as rows would be loaded twice otherwise.

```sh
cargo test --locked
cargo test --locked -- --ignored   # asks the real service, three requests
```
