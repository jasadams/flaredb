# flaredb-kafka

Kafka (and Redpanda) ingestion for `flaredb-engine`. Give a `KafkaConnector` to
`EngineOptions::stream_connector` and tables with ingestion settings stream from
their topics. A workspace that depends on it also needs the `[patch]` entries in
`../flaredb-engine/README.md`.

## librdkafka on systems without libcurl headers

`rdkafka-sys` 4.10.0 includes `curl/curl.h` even with curl support off. Where
those headers are missing (a Linux build image without `libcurl` development
files), copy `.cargo/stub-includes` and this setting from `.cargo/config.toml`
into the embedding workspace:

```toml
[env]
C_INCLUDE_PATH = { value = ".cargo/stub-includes", relative = true }
```
