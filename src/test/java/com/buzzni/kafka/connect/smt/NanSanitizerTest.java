package com.buzzni.kafka.connect.smt;

import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NanSanitizerTest {

    private final NanSanitizer<SourceRecord> xform = new NanSanitizer.Value<>();

    @AfterEach
    void tearDown() {
        xform.close();
    }

    private SourceRecord record(Object value) {
        // schemaless value (schema == null)
        return new SourceRecord(null, null, "topic", null, null, value);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> applyValue(Object value) {
        xform.configure(Collections.emptyMap());
        SourceRecord out = xform.apply(record(value));
        return (Map<String, Object>) out.value();
    }

    @Test
    void replacesTopLevelNanString() {
        Map<String, Object> in = new LinkedHashMap<>();
        in.put("outputRowCount", "NaN");
        in.put("rows", 100L);
        Map<String, Object> out = applyValue(in);
        assertNull(out.get("outputRowCount"));
        assertEquals(100L, out.get("rows"));
    }

    @Test
    void replacesNestedAndListNan() {
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("p50", "NaN");
        stats.put("p99", "12.5");
        List<Object> estimates = new ArrayList<>();
        Map<String, Object> est = new HashMap<>();
        est.put("outputRowCount", "NaN");
        est.put("cpu", 3.14);
        estimates.add(est);
        Map<String, Object> in = new LinkedHashMap<>();
        in.put("statistics", stats);
        in.put("estimates", estimates);

        Map<String, Object> out = applyValue(in);

        @SuppressWarnings("unchecked")
        Map<String, Object> outStats = (Map<String, Object>) out.get("statistics");
        assertNull(outStats.get("p50"));
        assertEquals("12.5", outStats.get("p99"));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> outEst = (List<Map<String, Object>>) out.get("estimates");
        assertNull(outEst.get(0).get("outputRowCount"));
        assertEquals(3.14, outEst.get(0).get("cpu"));
    }

    @Test
    void replacesInfinityTokensAndDoubleNonFinite() {
        Map<String, Object> in = new LinkedHashMap<>();
        in.put("a", "Infinity");
        in.put("b", "-Infinity");
        in.put("c", "+Infinity");
        in.put("d", Double.NaN);
        in.put("e", Double.POSITIVE_INFINITY);
        in.put("f", 1.0d);
        Map<String, Object> out = applyValue(in);
        assertNull(out.get("a"));
        assertNull(out.get("b"));
        assertNull(out.get("c"));
        assertNull(out.get("d"));
        assertNull(out.get("e"));
        assertEquals(1.0d, out.get("f"));
    }

    @Test
    void keepsNormalStringsUntouched() {
        Map<String, Object> in = new LinkedHashMap<>();
        in.put("query", "SELECT 1");
        in.put("note", "not a number");   // contains 'NaN' substring but not equal
        Map<String, Object> out = applyValue(in);
        assertEquals("SELECT 1", out.get("query"));
        assertEquals("not a number", out.get("note"));
    }

    @Test
    void caseInsensitiveOption() {
        NanSanitizer<SourceRecord> ci = new NanSanitizer.Value<>();
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(NanSanitizer.CASE_INSENSITIVE_CONFIG, "true");
        ci.configure(cfg);
        Map<String, Object> in = new LinkedHashMap<>();
        in.put("x", "nan");
        SourceRecord out = ci.apply(new SourceRecord(null, null, "t", null, null, in));
        @SuppressWarnings("unchecked")
        Map<String, Object> v = (Map<String, Object>) out.value();
        assertNull(v.get("x"));
        ci.close();
    }

    @Test
    void passesThroughNullValue() {
        xform.configure(Collections.emptyMap());
        SourceRecord out = xform.apply(record(null));
        assertNull(out.value());
    }

    @Test
    void customTokens() {
        NanSanitizer<SourceRecord> custom = new NanSanitizer.Value<>();
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(NanSanitizer.TOKENS_CONFIG, "NULLISH,N/A");
        custom.configure(cfg);
        Map<String, Object> in = new LinkedHashMap<>();
        in.put("a", "NULLISH");
        in.put("b", "NaN");   // not in custom token set anymore
        SourceRecord out = custom.apply(new SourceRecord(null, null, "t", null, null, in));
        @SuppressWarnings("unchecked")
        Map<String, Object> v = (Map<String, Object>) out.value();
        assertNull(v.get("a"));
        assertEquals("NaN", v.get("b"));
        custom.close();
    }
}
