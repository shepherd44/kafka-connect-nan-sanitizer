# kafka-connect-nan-sanitizer

Kafka Connect Single Message Transform (SMT) that recursively replaces non-finite
numeric tokens — `NaN`, `Infinity`, `-Infinity`, `+Infinity` (and `Double`/`Float`
`NaN`/`Infinite`) — with `null` in **schemaless** records.

## Why

Trino's `QueryCompletedEvent` JSON encodes uncomputable cost estimates / percentiles
as the string `"NaN"`. Sinks that coerce those fields to numeric columns
(e.g. Tabular `iceberg-kafka-connect` calling `Long.parseLong("NaN")`) throw
`NumberFormatException` and the task FAILs. This SMT nulls the offending values so the
rest of the record flows through, letting you keep the full `statistics` payload instead
of dropping it.

## Usage

Connector config (use the `$Value` variant for the record value):

```properties
transforms=nanSanitize
transforms.nanSanitize.type=com.buzzni.kafka.connect.smt.NanSanitizer$Value
# optional
transforms.nanSanitize.tokens=NaN,Infinity,-Infinity,+Infinity
transforms.nanSanitize.case.insensitive=false
```

Strimzi `KafkaConnector`:

```yaml
spec:
  config:
    transforms: extractPayload,stripIoMetadata,nanSanitize
    transforms.nanSanitize.type: com.buzzni.kafka.connect.smt.NanSanitizer$Value
```

### Config

| key | default | description |
|-----|---------|-------------|
| `tokens` | `NaN,Infinity,-Infinity,+Infinity` | string tokens replaced with null |
| `case.insensitive` | `false` | match tokens case-insensitively |

Only schemaless values (e.g. `JsonConverter` with `schemas.enable=false`, value is a
`Map`) are processed. Records carrying a Connect schema (`Struct`) pass through unchanged.

## Build

```bash
mvn -B clean verify
# produces target/kafka-connect-nan-sanitizer-<version>.jar
```

The only compile dependency (`connect-api`, `connect-transforms`) is `provided` by the
Connect runtime, so the JAR is self-contained and plugin-path-droppable.

## Deploy (Strimzi spec.build)

`release.yml` builds the JAR and attaches it to a GitHub Release on tag push (`v*`),
printing the `sha512`. Add it as a plugin artifact to the KafkaConnect build:

```yaml
spec:
  build:
    plugins:
      - name: nan-sanitizer-smt
        artifacts:
          - type: jar
            url: https://github.com/shepherd44/kafka-connect-nan-sanitizer/releases/download/v1.0.0/kafka-connect-nan-sanitizer-1.0.0.jar
            sha512sum: <from release notes>
```

## License

Apache-2.0
