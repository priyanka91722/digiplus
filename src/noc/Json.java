package noc;

import java.util.List;
import java.util.Locale;

/** Minimal dependency-free JSON builder that always injects handover_ref. */
public final class Json {

    private Json() {}

    public static String escape(String s) {
        if (s == null) return "null";
        StringBuilder sb = new StringBuilder(s.length() + 2);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb.toString();
    }

    public static String stringArray(List<String> items) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append(escape(items.get(i)));
        }
        sb.append(']');
        return sb.toString();
    }

    /** Wraps inner JSON object fields with the required top-level handover_ref field. */
    public static String apiDocument(String innerFieldsJson) {
        String trimmed = innerFieldsJson == null ? "" : innerFieldsJson.trim();
        if (trimmed.isEmpty()) {
            return "{\"handover_ref\":" + escape(Config.HANDOVER_REF) + "}";
        }
        return "{\"handover_ref\":" + escape(Config.HANDOVER_REF) + "," + trimmed + "}";
    }
}
