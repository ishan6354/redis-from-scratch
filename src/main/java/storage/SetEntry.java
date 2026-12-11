package storage;

public record SetEntry(
        String member,
        double score,
        Double longitude,
        Double latitude
) {
    public SetEntry(String member, double score) {
        this(member, score, null, null);
    }
}