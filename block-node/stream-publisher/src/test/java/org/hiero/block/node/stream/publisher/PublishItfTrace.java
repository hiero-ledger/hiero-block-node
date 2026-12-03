// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.publisher;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/// Zero-dependency reader for Quint Model-Based Testing (`quint run --mbt --out-itf=...`)
/// Informal Trace Format (ITF) JSON files and trace provenance metadata.
///
/// Keeping ITF parsing self-contained avoids adding third-party JSON dependencies to
/// `stream-publisher` tests and ensures routine `./gradlew :stream-publisher:test` runs
/// require neither Quint nor external tooling.
final class PublishItfTrace {

    private final TraceMetadata metadata;
    private final String metaStatus;
    private final List<Step> steps;

    PublishItfTrace(final TraceMetadata metadata, final List<Step> steps) {
        this(metadata, "handwritten", steps);
    }

    PublishItfTrace(final TraceMetadata metadata, final String metaStatus, final List<Step> steps) {
        this.metadata = Objects.requireNonNull(metadata);
        this.metaStatus = metaStatus != null ? metaStatus : "unknown";
        this.steps = List.copyOf(Objects.requireNonNull(steps));
    }

    TraceMetadata metadata() {
        return metadata;
    }

    /// Returns `#meta.status` from the ITF header (for example `"violation"` or `"ok"`).
    String metaStatus() {
        return metaStatus;
    }

    List<Step> steps() {
        return steps;
    }

    /// Formats a short, human-readable trace listing each action and its picks.
    String formatReadable() {
        final StringBuilder sb = new StringBuilder();
        sb.append("Trace: ").append(metadata.traceName()).append('\n');
        sb.append("  modelRevision: ").append(metadata.modelRevision()).append('\n');
        sb.append("  quintVersion:  ").append(metadata.quintVersion()).append('\n');
        sb.append("  instance:      ").append(metadata.instance()).append('\n');
        sb.append("  property:      ").append(metadata.property()).append('\n');
        sb.append("  bounds:        ").append(metadata.bounds()).append('\n');
        sb.append("  seed:          ").append(metadata.seed()).append('\n');
        sb.append("  steps (").append(steps.size()).append("):\n");
        for (final Step step : steps) {
            sb.append("    #")
                    .append(step.index())
                    .append(' ')
                    .append(step.formatShort())
                    .append('\n');
        }
        return sb.toString();
    }

    /// Loads an ITF trace from the test classpath under `publish-model/traces/`.
    static PublishItfTrace loadFromClasspath(final String fileName, final TraceMetadata metadata) {
        final String resourcePath = "/publish-model/traces/" + fileName;
        try (InputStream in = PublishItfTrace.class.getResourceAsStream(resourcePath)) {
            if (in == null) {
                throw new IllegalStateException("Missing classpath ITF trace resource: " + resourcePath);
            }
            final String json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            return parse(json, metadata);
        } catch (final IOException e) {
            throw new IllegalStateException("Failed reading classpath ITF trace " + resourcePath, e);
        }
    }

    /// Loads an ITF trace from a filesystem path.
    static PublishItfTrace loadFromPath(final Path path, final TraceMetadata metadata) {
        try {
            final String json = Files.readString(path, StandardCharsets.UTF_8);
            return parse(json, metadata);
        } catch (final IOException e) {
            throw new IllegalStateException("Failed reading ITF trace " + path, e);
        }
    }

    /// Parses raw ITF JSON emitted by `quint run --mbt --out-itf=...`.
    @SuppressWarnings("unchecked")
    static PublishItfTrace parse(final String json, final TraceMetadata fallbackMetadata) {
        final Object rootObj = new JsonParser(json).parseValue();
        if (!(rootObj instanceof Map<?, ?> root)) {
            throw new IllegalArgumentException("Expected top-level JSON object in ITF trace");
        }
        String parsedMetaStatus = "unknown";
        final Object metaObj = root.get("#meta");
        if (metaObj instanceof Map<?, ?> metaMap) {
            final String s = asString(metaMap.get("status"));
            if (s != null) {
                parsedMetaStatus = s;
            }
        }
        final Object statesObj = root.get("states");
        if (!(statesObj instanceof List<?> states)) {
            throw new IllegalArgumentException("Expected 'states' array in ITF trace");
        }
        final List<Step> parsedSteps = new ArrayList<>();
        for (int i = 0; i < states.size(); i++) {
            final Map<String, Object> state = (Map<String, Object>) states.get(i);
            final String action = asString(state.get("mbt::actionTaken"));
            if (action == null || "init".equals(action)) {
                continue;
            }
            final Map<String, Object> picks = (Map<String, Object>) state.get("mbt::nondetPicks");
            final String pub = extractSomeString(picks, "p");
            final Long blockNum = extractSomeLong(picks, "n");
            parsedSteps.add(new Step(i, action, pub, blockNum != null ? blockNum : -1L));
        }
        return new PublishItfTrace(fallbackMetadata, parsedMetaStatus, parsedSteps);
    }

    /// Parses a manifest JSON file from a filesystem path.
    static Map<String, TraceMetadata> loadManifestFromPath(final Path manifestPath) {
        try {
            final String json = Files.readString(manifestPath, StandardCharsets.UTF_8);
            return parseManifest(json);
        } catch (final IOException e) {
            throw new IllegalStateException("Failed reading trace manifest " + manifestPath, e);
        }
    }

    /// Parses the manifest JSON (`publish-model/traces/manifest.json`) mapping trace names to metadata.
    @SuppressWarnings("unchecked")
    static Map<String, TraceMetadata> loadManifestFromClasspath() {
        final String resourcePath = "/publish-model/traces/manifest.json";
        try (InputStream in = PublishItfTrace.class.getResourceAsStream(resourcePath)) {
            if (in == null) {
                throw new IllegalStateException("Missing trace manifest: " + resourcePath);
            }
            final String json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            return parseManifest(json);
        } catch (final IOException e) {
            throw new IllegalStateException("Failed reading trace manifest " + resourcePath, e);
        }
    }

    @SuppressWarnings("unchecked")
    static Map<String, TraceMetadata> parseManifest(final String json) {
        final Map<String, Object> root = (Map<String, Object>) new JsonParser(json).parseValue();
        final String modelRevision = asString(root.get("modelRevision"));
        final String quintVersion = asString(root.get("quintVersion"));
        final List<Object> entries = (List<Object>) root.get("traces");
        final Map<String, TraceMetadata> result = new LinkedHashMap<>();
        if (entries != null) {
            for (final Object obj : entries) {
                final Map<String, Object> entry = (Map<String, Object>) obj;
                final String file = asString(entry.get("file"));
                result.put(
                        file,
                        new TraceMetadata(
                                file,
                                modelRevision != null ? modelRevision : "unknown",
                                quintVersion != null ? quintVersion : "0.33.0",
                                asString(entry.get("instance")),
                                asString(entry.get("property")),
                                asString(entry.get("bounds")),
                                asString(entry.get("seed")),
                                asLong(entry.get("baseBlock"), 8L),
                                asLong(entry.get("maxBlock"), 10L),
                                (int) asLong(entry.get("stallK"), 3L),
                                Boolean.TRUE.equals(entry.get("inOrderStorage")),
                                asString(entry.get("category"))));
            }
        }
        return result;
    }

    private static String asString(final Object obj) {
        return obj == null ? null : obj.toString();
    }

    private static long asLong(final Object obj, final long defaultValue) {
        if (obj instanceof Number num) {
            return num.longValue();
        }
        if (obj instanceof String s) {
            return Long.parseLong(s);
        }
        return defaultValue;
    }

    @SuppressWarnings("unchecked")
    private static String extractSomeString(final Map<String, Object> picks, final String key) {
        if (picks == null) {
            return null;
        }
        final Object entry = picks.get(key);
        if (entry instanceof Map<?, ?> map && "Some".equals(map.get("tag"))) {
            return asString(map.get("value"));
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static Long extractSomeLong(final Map<String, Object> picks, final String key) {
        if (picks == null) {
            return null;
        }
        final Object entry = picks.get(key);
        if (entry instanceof Map<?, ?> map && "Some".equals(map.get("tag"))) {
            final Object value = map.get("value");
            if (value instanceof Map<?, ?> bigIntMap && bigIntMap.containsKey("#bigint")) {
                return Long.parseLong(bigIntMap.get("#bigint").toString());
            }
            if (value instanceof Number num) {
                return num.longValue();
            }
            if (value instanceof String s) {
                return Long.parseLong(s);
            }
        }
        return null;
    }

    /// Provenance and configuration metadata for a model-generated or handwritten trace.
    record TraceMetadata(
            String traceName,
            String modelRevision,
            String quintVersion,
            String instance,
            String property,
            String bounds,
            String seed,
            long baseBlock,
            long maxBlock,
            int stallK,
            boolean inOrderStorage,
            String category) {

        static TraceMetadata handwritten(
                final String traceName, final long baseBlock, final long maxBlock, final int stallK) {
            return new TraceMetadata(
                    traceName,
                    "handwritten",
                    "none",
                    "handwritten",
                    "contract",
                    "base=%d, max=%d, stallK=%d".formatted(baseBlock, maxBlock, stallK),
                    "none",
                    baseBlock,
                    maxBlock,
                    stallK,
                    true,
                    "handwritten");
        }
    }

    /// A single replayable step decoded from an ITF state transition.
    record Step(int index, String action, String publisher, long blockNumber) {
        String formatShort() {
            return switch (action) {
                case "actSendHeader", "actSendEnd" -> "%s(%s, block=%d)".formatted(action, publisher, blockNumber);
                case "actForward", "actVerifyOk", "actPersistOk" -> "%s(block=%d)".formatted(action, blockNumber);
                case "actDisconnect", "actConnect", "actRecvReply" -> "%s(%s)".formatted(action, publisher);
                case "actDrainScheduled" -> "actDrainScheduled()";
                default -> throw new IllegalArgumentException("Unknown replay action: " + action);
            };
        }

        static Step sendHeader(final int index, final String publisher, final long block) {
            return new Step(index, "actSendHeader", publisher, block);
        }

        static Step sendEnd(final int index, final String publisher, final long block) {
            return new Step(index, "actSendEnd", publisher, block);
        }

        static Step forward(final int index, final long block) {
            return new Step(index, "actForward", null, block);
        }

        static Step verifyOk(final int index, final long block) {
            return new Step(index, "actVerifyOk", null, block);
        }

        static Step persistOk(final int index, final long block) {
            return new Step(index, "actPersistOk", null, block);
        }
    }

    /// Minimal recursive-descent JSON parser for ITF files.
    private static final class JsonParser {
        private final String input;
        private int pos;

        JsonParser(final String input) {
            this.input = Objects.requireNonNull(input);
        }

        Object parseValue() {
            skipWhitespace();
            if (pos >= input.length()) {
                throw new IllegalArgumentException("Unexpected end of JSON input");
            }
            final char c = input.charAt(pos);
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't' -> parseLiteral("true", Boolean.TRUE);
                case 'f' -> parseLiteral("false", Boolean.FALSE);
                case 'n' -> parseLiteral("null", null);
                default -> parseNumber();
            };
        }

        private Map<String, Object> parseObject() {
            expect('{');
            final Map<String, Object> map = new LinkedHashMap<>();
            skipWhitespace();
            if (peek('}')) {
                pos++;
                return map;
            }
            while (true) {
                skipWhitespace();
                final String key = parseString();
                skipWhitespace();
                expect(':');
                final Object value = parseValue();
                map.put(key, value);
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else {
                    expect('}');
                    return map;
                }
            }
        }

        private List<Object> parseArray() {
            expect('[');
            final List<Object> list = new ArrayList<>();
            skipWhitespace();
            if (peek(']')) {
                pos++;
                return list;
            }
            while (true) {
                list.add(parseValue());
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else {
                    expect(']');
                    return list;
                }
            }
        }

        private String parseString() {
            expect('"');
            final StringBuilder sb = new StringBuilder();
            while (pos < input.length()) {
                final char c = input.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= input.length()) {
                        throw new IllegalArgumentException("Unterminated escape sequence in JSON string");
                    }
                    final char esc = input.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            final String hex = input.substring(pos, pos + 4);
                            sb.append((char) Integer.parseInt(hex, 16));
                            pos += 4;
                        }
                        default -> throw new IllegalArgumentException("Invalid JSON escape: \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        private Number parseNumber() {
            final int start = pos;
            if (peek('-')) {
                pos++;
            }
            while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                pos++;
            }
            boolean isFloat = false;
            if (peek('.')) {
                isFloat = true;
                pos++;
                while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            if (peek('e') || peek('E')) {
                isFloat = true;
                pos++;
                if (peek('+') || peek('-')) {
                    pos++;
                }
                while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            final String token = input.substring(start, pos);
            return isFloat ? Double.parseDouble(token) : Long.parseLong(token);
        }

        private Object parseLiteral(final String literal, final Object value) {
            if (input.startsWith(literal, pos)) {
                pos += literal.length();
                return value;
            }
            throw new IllegalArgumentException("Expected '" + literal + "' at position " + pos);
        }

        private void skipWhitespace() {
            while (pos < input.length()) {
                final char c = input.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        private boolean peek(final char expected) {
            return pos < input.length() && input.charAt(pos) == expected;
        }

        private void expect(final char expected) {
            if (pos >= input.length() || input.charAt(pos) != expected) {
                throw new IllegalArgumentException("Expected '" + expected + "' at position " + pos);
            }
            pos++;
        }
    }
}
