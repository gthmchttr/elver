# elver-connector-nws

Reads weather in the United States from the
[National Weather Service](https://www.weather.gov/documentation/services-web-api). It needs no key,
and only reads.

```yaml
from: { nws: { stations: [KNYC], grids: ["OKX/33,42"], areas: [NY] } }
to:   { duckdb: { path: weather.db } }
streams: [observations, forecast, alerts]
```

| Stream | Needs | Columns |
| --- | --- | --- |
| `observations` | `stations` | `station`, `time`, `description`, `temperature_c`, `dewpoint_c`, `humidity_percent`, `wind_kmh`, `wind_degrees`, `pressure_pa` |
| `forecast` | `grids` | `grid`, `start`, `end`, `temperature_c`, `rain_percent`, `wind_speed`, `wind_direction`, `description`: hour by hour |
| `alerts` | nothing | `id`, `event`, `severity`, `urgency`, `sent`, `expires`, `area`, `headline`, `description`: those active now |

`observations` can be resumed, and then only asks for what is new. The service keeps about a week of
them, so run at least that often. `forecast` and `alerts` are read in full.

To find the grid of a place, open `https://api.weather.gov/points/40.71,-74.01` with its latitude and
longitude. `gridId`, `gridX` and `gridY` of the answer make `"OKX/33,42"`.

| Setting | Default | |
| --- | --- | --- |
| `stations` | none | codes of weather stations |
| `grids` | none | squares of the forecast |
| `areas` | all | states of which alerts are read, by two letters |
| `url` | the public service | the address of a server of your own |
| `allow_http` | `false` | allow `http://` for it |

```sh
cargo test --locked
cargo test --locked -- --ignored   # asks the real service
```
