package yelp;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Makes a few JSON lines safe for the report (not a MapReduce job; it reads a handful of lines on stdin):
 * review and tip text is replaced by its length (Yelp's terms forbid displaying it), long nested fields
 * (attributes, hours) and long check-in time lists are shortened.
 *
 *   hdfs dfs -cat <review file> | head -5 | java -cp yelp-mr.jar yelp.RedactSnippet
 */
public final class RedactSnippet {
    @SuppressWarnings("unchecked")
    public static void main(String[] args) throws Exception {
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        PrintStream out = new PrintStream(System.out, true, "UTF-8");
        String line;
        while ((line = in.readLine()) != null) {
            if (line.trim().isEmpty()) continue;
            Map<String, Object> r = JsonLite.parseObject(line);
            if (r.containsKey("text")) {
                Object t = r.get("text");
                String s = t == null ? "" : t.toString();
                r.put("text", "<text omitted: " + s.codePointCount(0, s.length()) + " characters>");
            }
            Object d = r.get("date");                       // check-ins: one long list of times; keep the first 3
            if (d instanceof String && ((String) d).split(",").length > 3) {
                String[] times = ((String) d).split(",");
                r.put("date", times[0].trim() + ", " + times[1].trim() + ", " + times[2].trim()
                        + ", ... (" + (times.length - 3) + " more)");
            }
            for (String k : new String[] {"attributes", "hours"}) {
                Object v = r.get(k);
                if (v instanceof Map && ((Map<String, Object>) v).size() > 2) {
                    Map<String, Object> m = (Map<String, Object>) v;
                    Map<String, Object> shortMap = new LinkedHashMap<>();
                    List<String> keys = new ArrayList<>(m.keySet());
                    shortMap.put(keys.get(0), m.get(keys.get(0)));
                    shortMap.put(keys.get(1), m.get(keys.get(1)));
                    shortMap.put("...", (m.size() - 2) + " more");
                    r.put(k, shortMap);
                }
            }
            out.println(JsonLite.write(r));
        }
    }
}
