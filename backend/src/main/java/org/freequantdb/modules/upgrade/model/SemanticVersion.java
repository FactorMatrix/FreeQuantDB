package org.freequantdb.modules.upgrade.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Strict SemVer/PEP-440 subset comparator used for GitHub Release version comparisons. */
public final class SemanticVersion implements Comparable<SemanticVersion> {
    private static final Pattern PATTERN = Pattern.compile(
            "^v?(\\d+)\\.(\\d+)\\.(\\d+)(?:[-.]?(dev|a|alpha|b|beta|rc)[-.]?(\\d*))?$",
            Pattern.CASE_INSENSITIVE);

    private static final int RANK_DEV = 0;
    private static final int RANK_ALPHA = 1;
    private static final int RANK_BETA = 2;
    private static final int RANK_RC = 3;
    private static final int RANK_STABLE = 4;

    private final int major;
    private final int minor;
    private final int patch;
    private final int preRank;
    private final int preNumber;
    private final String canonical;

    private SemanticVersion(int major, int minor, int patch, int preRank, int preNumber, String canonical) {
        this.major = major;
        this.minor = minor;
        this.patch = patch;
        this.preRank = preRank;
        this.preNumber = preNumber;
        this.canonical = canonical;
    }

    public static SemanticVersion parse(String raw) {
        if (raw == null) throw new IllegalArgumentException("Version must not be null");
        String trimmed = raw.strip();
        Matcher matcher = PATTERN.matcher(trimmed);
        if (!matcher.matches()) throw new IllegalArgumentException("Invalid version: " + raw);
        int major = Integer.parseInt(matcher.group(1));
        int minor = Integer.parseInt(matcher.group(2));
        int patch = Integer.parseInt(matcher.group(3));
        String label = matcher.group(4);
        String numberRaw = matcher.group(5);
        int preRank = RANK_STABLE;
        int preNumber = 0;
        String canonical;
        if (label == null || label.isEmpty()) {
            canonical = major + "." + minor + "." + patch;
        } else {
            String normalizedLabel = switch (label.toLowerCase(Locale.ROOT)) {
                case "dev" -> { preRank = RANK_DEV; yield "dev"; }
                case "a", "alpha" -> { preRank = RANK_ALPHA; yield "a"; }
                case "b", "beta" -> { preRank = RANK_BETA; yield "b"; }
                case "rc" -> { preRank = RANK_RC; yield "rc"; }
                default -> throw new IllegalArgumentException("Unsupported prerelease tag: " + label);
            };
            preNumber = numberRaw == null || numberRaw.isEmpty() ? 0 : Integer.parseInt(numberRaw);
            canonical = major + "." + minor + "." + patch
                    + (preRank == RANK_DEV ? ".dev" : normalizedLabel) + preNumber;
        }
        return new SemanticVersion(major, minor, patch, preRank, preNumber, canonical);
    }

    public int major() { return major; }
    public int minor() { return minor; }
    public int patch() { return patch; }
    public boolean isPrerelease() { return preRank < RANK_STABLE; }
    public String canonical() { return canonical; }

    @Override
    public int compareTo(SemanticVersion other) {
        int c = Integer.compare(this.major, other.major);
        if (c != 0) return c;
        c = Integer.compare(this.minor, other.minor);
        if (c != 0) return c;
        c = Integer.compare(this.patch, other.patch);
        if (c != 0) return c;
        c = Integer.compare(this.preRank, other.preRank);
        if (c != 0) return c;
        return Integer.compare(this.preNumber, other.preNumber);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof SemanticVersion that)) return false;
        return major == that.major && minor == that.minor && patch == that.patch
                && preRank == that.preRank && preNumber == that.preNumber;
    }

    @Override
    public int hashCode() {
        return Objects.hash(major, minor, patch, preRank, preNumber);
    }

    @Override
    public String toString() { return canonical; }

    public static SemanticVersion max(List<SemanticVersion> versions) {
        if (versions.isEmpty()) throw new IllegalArgumentException("Empty version list");
        List<SemanticVersion> sorted = new ArrayList<>(versions);
        sorted.sort(SemanticVersion::compareTo);
        return sorted.get(sorted.size() - 1);
    }
}
