/*
 * Copyright 2026 Buzzni
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 */
package com.buzzni.kafka.connect.smt;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.transforms.Transformation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Schemaless Kafka Connect SMT that recursively replaces non-finite numeric tokens
 * with {@code null}.
 *
 * <p>Motivation: Trino's {@code QueryCompletedEvent} JSON encodes uncomputable cost
 * estimates / percentiles as the string {@code "NaN"} (also {@code "Infinity"} /
 * {@code "-Infinity"}). Downstream sinks that coerce those fields to numeric Iceberg
 * columns (e.g. Tabular iceberg-kafka-connect calling {@code Long.parseLong("NaN")})
 * throw {@link NumberFormatException} and the task FAILs. Replacing the offending
 * values with {@code null} lets the rest of the record flow through unchanged.
 *
 * <p>Operates on schemaless values only (JsonConverter with {@code schemas.enable=false},
 * i.e. the value is a {@link Map}). Records carrying a Connect schema, or non-Map values,
 * are passed through untouched.
 *
 * <p>Config:
 * <ul>
 *   <li>{@code tokens} — comma separated string tokens treated as non-finite
 *       (default {@code "NaN,Infinity,-Infinity,+Infinity"}).</li>
 *   <li>{@code case.insensitive} — match tokens case-insensitively (default {@code false}).</li>
 * </ul>
 *
 * <p>Use the nested {@link Value} (or {@link Key}) variant in connector config:
 * <pre>
 * transforms=nanSanitize
 * transforms.nanSanitize.type=com.buzzni.kafka.connect.smt.NanSanitizer$Value
 * </pre>
 */
public abstract class NanSanitizer<R extends ConnectRecord<R>> implements Transformation<R> {

    public static final String TOKENS_CONFIG = "tokens";
    public static final String CASE_INSENSITIVE_CONFIG = "case.insensitive";

    private static final String DEFAULT_TOKENS = "NaN,Infinity,-Infinity,+Infinity";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(TOKENS_CONFIG, ConfigDef.Type.LIST, Arrays.asList(DEFAULT_TOKENS.split(",")),
                    ConfigDef.Importance.LOW,
                    "Comma separated string tokens that should be replaced with null.")
            .define(CASE_INSENSITIVE_CONFIG, ConfigDef.Type.BOOLEAN, false,
                    ConfigDef.Importance.LOW,
                    "Match tokens case-insensitively.");

    private Set<String> tokens;
    private boolean caseInsensitive;

    @Override
    public void configure(Map<String, ?> props) {
        @SuppressWarnings("unchecked")
        List<String> configured = (List<String>) CONFIG_DEF.parse(props).get(TOKENS_CONFIG);
        this.caseInsensitive = (Boolean) CONFIG_DEF.parse(props).get(CASE_INSENSITIVE_CONFIG);
        this.tokens = configured.stream()
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(s -> caseInsensitive ? s.toLowerCase() : s)
                .collect(Collectors.toCollection(HashSet::new));
    }

    @Override
    public R apply(R record) {
        Object value = operatingValue(record);
        if (value == null) {
            return record;
        }
        // 스키마가 있는 레코드(Struct)는 대상 아님 — 그대로 통과.
        if (operatingSchema(record) != null) {
            return record;
        }
        Object cleaned = sanitize(value);
        return newRecord(record, cleaned);
    }

    private Object sanitize(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) value;
            Map<Object, Object> out = new LinkedHashMap<>(map.size() * 2);
            for (Map.Entry<?, ?> e : map.entrySet()) {
                out.put(e.getKey(), sanitize(e.getValue()));
            }
            return out;
        }
        if (value instanceof List) {
            List<?> list = (List<?>) value;
            List<Object> out = new ArrayList<>(list.size());
            for (Object item : list) {
                out.add(sanitize(item));
            }
            return out;
        }
        if (value instanceof String) {
            String s = (String) value;
            String probe = caseInsensitive ? s.toLowerCase() : s;
            return tokens.contains(probe) ? null : s;
        }
        if (value instanceof Double) {
            double d = (Double) value;
            return (Double.isNaN(d) || Double.isInfinite(d)) ? null : value;
        }
        if (value instanceof Float) {
            float f = (Float) value;
            return (Float.isNaN(f) || Float.isInfinite(f)) ? null : value;
        }
        return value;
    }

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    public void close() {
        // no-op
    }

    protected abstract Object operatingValue(R record);

    protected abstract Object operatingSchema(R record);

    protected abstract R newRecord(R record, Object updatedValue);

    /** Sanitize the record key. */
    public static final class Key<R extends ConnectRecord<R>> extends NanSanitizer<R> {
        @Override
        protected Object operatingValue(R record) {
            return record.key();
        }

        @Override
        protected Object operatingSchema(R record) {
            return record.keySchema();
        }

        @Override
        protected R newRecord(R record, Object updatedValue) {
            return record.newRecord(record.topic(), record.kafkaPartition(),
                    record.keySchema(), updatedValue,
                    record.valueSchema(), record.value(), record.timestamp());
        }
    }

    /** Sanitize the record value. */
    public static final class Value<R extends ConnectRecord<R>> extends NanSanitizer<R> {
        @Override
        protected Object operatingValue(R record) {
            return record.value();
        }

        @Override
        protected Object operatingSchema(R record) {
            return record.valueSchema();
        }

        @Override
        protected R newRecord(R record, Object updatedValue) {
            return record.newRecord(record.topic(), record.kafkaPartition(),
                    record.keySchema(), record.key(),
                    record.valueSchema(), updatedValue, record.timestamp());
        }
    }
}
