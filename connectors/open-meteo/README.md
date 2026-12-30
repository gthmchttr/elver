# elver-connector-open-meteo

Reads weather history and forecasts from [Open-Meteo](https://open-meteo.com). **Beta**: history is
tested on the real service, forecasts only with answers as its documents describe them. It only
reads.

**The free service is for non-commercial use only.** For commercial use, buy access and set `key`. The
data has the licence CC BY 4.0: name Open-Meteo where you show it.

```yaml
from:
  open-meteo:
    places: { berlin: [52.52, 13.41], rome: [41.89, 12.48] }
    daily: [temperature_2m_max, precipitation_sum]
    from: 2024-01-01
to: { duckdb: { path: weather.db } }
streams:
  - daily: { read: resume }
  - forecast_daily
```

| Stream | Columns | |
| --- | --- | --- |
| `daily`, `hourly` | `place`, `date` or `time`, and one for each value | the history, if `from` is set |
| `forecast_daily`, `forecast_hourly` | the same, and `fetched_at` | the forecast of now |

- The names in `daily` and `hourly` are those of the [API](https://open-meteo.com/en/docs). Values are `double`; `sunrise` and `sunset` are times in `zone`.
- `time` is in UTC, and so is a day unless you set `zone`.
- The key is the place and the day or the time.
- A forecast replaces the last one. To keep all of them, use `read: full` and `write: append`: `fetched_at` tells them apart.

## Settings

| Setting | Default | |
| --- | --- | --- |
| `places` | required | names of yours, each with latitude and longitude |
| `daily`, `hourly` | one is required | the values to read |
| `from`, `to` | | the first and the last day of the history |
| `delay` | `7` | days until the history of a day counts as complete |
| `again` | `0` | with `write: merge`, days before the last run to read again |
| `forecast_days` | `7` | up to 16 |
| `zone` | `UTC` | the time zone in which a day begins, like `Europe/Berlin` |
| `params` | | more for the API, like `{temperature_unit: fahrenheit, models: era5}` |
| `key` | | the key of a customer. It is sent in a header, to the servers for customers |
| `url`, `archive_url` | the public service | addresses for forecasts and history, with `/v1` |
| `allow_http` | `false` | allow `http://` for them |

A place that you add later gets its history from `from` on. A value that you add later is only there for
the days that follow: drop the target to load all of it. Do not give an old name to another place.

The free service allows 600 requests in a minute, 5,000 in an hour and 10,000 in a day, where a long time
or many values count as several. Elver sends one at a time, and waits if the service asks for it.

```sh
cargo test --locked
cargo test --locked -- --ignored   # asks the real service, three requests
```
