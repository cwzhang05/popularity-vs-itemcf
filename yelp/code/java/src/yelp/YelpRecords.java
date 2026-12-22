package yelp;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.Map;

/**
 * Parsing and validation rules shared by all Yelp MapReduce jobs.
 *
 * Raw input:   yelp_academic_dataset_review.json, one JSON object per line.
 * Clean input: output of CleanJob, "user_id \t business_id \t timestamp" (positive interactions only).
 */
public final class YelpRecords {
    public static final int POSITIVE_MIN_STARS = 4;          // positive interaction = 4 or 5 stars
    public static final long TS_MIN = 1072915200L;           // 2004-01-01 UTC (Yelp was founded in 2004)
    public static final long TS_MAX = 1767225600L;           // 2026-01-01 UTC
    public static final String COUNTER_GROUP = "yelp";
    // STRICT rejects impossible dates such as 2021-02-30 (the default resolver would silently change it to Feb 28)
    private static final DateTimeFormatter DATE =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss").withResolverStyle(ResolverStyle.STRICT);

    private YelpRecords() {
    }

    /** A record that fails validation; the message is the reason, used as a counter name. */
    public static final class BadRecord extends Exception {
        private static final long serialVersionUID = 1L;

        public BadRecord(String reason) {
            super(reason, null, false, false);              // no stack trace: this is expected, frequent control flow
        }
    }

    /** One validated review. */
    public static final class Review {
        public final String reviewId, user, business;
        public final int stars;
        public final long ts;

        Review(String reviewId, String user, String business, int stars, long ts) {
            this.reviewId = reviewId;
            this.user = user;
            this.business = business;
            this.stars = stars;
            this.ts = ts;
        }

        public boolean positive() {
            return stars >= POSITIVE_MIN_STARS;
        }
    }

    public static Map<String, Object> json(String line) throws BadRecord {
        try {
            return JsonLite.parseObject(line);
        } catch (RuntimeException | StackOverflowError e) {     // StackOverflowError: absurdly deep nesting
            throw new BadRecord("malformed_json");
        }
    }

    public static boolean blank(Object v) {
        return v == null || v.toString().trim().isEmpty();
    }

    /** Non-empty ID without the characters used as separators ('|' in composite keys, tab between fields). */
    public static String id(Object v, String reason) throws BadRecord {
        if (blank(v)) throw new BadRecord(reason);
        String s = v.toString().trim();
        if (s.indexOf('|') >= 0 || s.indexOf('\t') >= 0) throw new BadRecord("bad_id_character");
        return s;
    }

    /** "2018-07-07 22:09:11" -> seconds since 1970. The field has no time zone; it is treated as UTC. */
    public static long epoch(Object date) throws BadRecord {
        if (blank(date)) throw new BadRecord("missing_date");
        long ts;
        try {
            ts = LocalDateTime.parse(date.toString().trim(), DATE).toEpochSecond(ZoneOffset.UTC);
        } catch (DateTimeParseException e) {
            throw new BadRecord("bad_date");
        }
        if (ts < TS_MIN || ts > TS_MAX) throw new BadRecord("date_out_of_range");
        return ts;
    }

    /** "2018-07-07 22:09:11" -> seconds since 1970 (UTC), or null if it is not a real date in that form. No range check. */
    public static Long dateSeconds(String date) {
        try {
            return LocalDateTime.parse(date.trim(), DATE).toEpochSecond(ZoneOffset.UTC);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    /** Validates one parsed review (checks in a fixed order, so each bad record gets exactly one reason). */
    public static Review review(Map<String, Object> r) throws BadRecord {
        String reviewId = id(r.get("review_id"), "missing_review_id");
        String user = id(r.get("user_id"), "missing_user_id");
        String business = id(r.get("business_id"), "missing_business_id");
        Object s = r.get("stars");
        if (blank(s)) throw new BadRecord("missing_stars");
        double stars;
        try {
            stars = (s instanceof Number) ? ((Number) s).doubleValue() : Double.parseDouble(s.toString());
        } catch (NumberFormatException e) {
            throw new BadRecord("missing_stars");
        }
        if (stars != Math.rint(stars) || stars < 1 || stars > 5) throw new BadRecord("stars_out_of_range");
        return new Review(reviewId, user, business, (int) stars, epoch(r.get("date")));
    }

    /** One line of CleanJob output -> {user_id, business_id, timestamp}. */
    public static String[] clean(String line) throws BadRecord {
        String[] f = line.split("\t", -1);
        if (f.length != 3) throw new BadRecord("malformed_clean_row");
        try {
            Long.parseLong(f[2]);
        } catch (NumberFormatException e) {
            throw new BadRecord("bad_clean_timestamp");
        }
        return f;
    }

    public static int year(long ts) {
        return Instant.ofEpochSecond(ts).atZone(ZoneOffset.UTC).getYear();
    }

    /** Integer value of a vote field (useful/funny/cool); missing counts as 0. */
    public static long votes(Object v) {
        if (v instanceof Number) return ((Number) v).longValue();
        if (blank(v)) return 0;
        return Long.parseLong(v.toString().trim());
    }
}
