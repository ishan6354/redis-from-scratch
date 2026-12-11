package storage;

import java.util.*;

public class SortedSetEntries {

    public final Map<String, Double> SearchbyName = new HashMap<>();

    public final TreeSet<SetEntry> SearchbyScore = new TreeSet<>(
            Comparator.comparingDouble(SetEntry::score).thenComparing(SetEntry::member)
    );

    public synchronized int add(double score, String member) {
        validateMember(member);
        if (Double.isNaN(score)) throw new IllegalArgumentException("Score cannot be NaN");

        Double oldScore = SearchbyName.get(member);
        if (oldScore != null) SearchbyScore.remove(new SetEntry(member, oldScore));

        SearchbyName.put(member, score);
        SearchbyScore.add(new SetEntry(member, score));

        return oldScore == null ? 1 : 0;
    }

    public synchronized Double getScore(String member) {
        validateMember(member);
        return SearchbyName.get(member);
    }

    public synchronized int size() {
        return SearchbyName.size();
    }

    public synchronized Integer rank(String member) {
        validateMember(member);

        int rank = 0;
        for (SetEntry entry : SearchbyScore) {
            if (entry.member().equals(member)) return rank;
            rank++;
        }
        return null;
    }

    public synchronized List<String> range(int start, int stop) {
        List<String> result = new ArrayList<>();
        int size = SearchbyScore.size();

        if (start < 0) start = size + start;
        if (stop < 0) stop = size + stop;

        start = Math.max(start, 0);
        stop = Math.min(stop, size - 1);

        if (start > stop || start >= size) return result;

        int index = 0;
        for (SetEntry entry : SearchbyScore) {
            if (index >= start && index <= stop) result.add(entry.member());
            if (index > stop) break;
            index++;
        }

        return result;
    }

    public synchronized boolean remove(String member) {
        validateMember(member);

        Double score = SearchbyName.remove(member);
        if (score == null) return false;

        SearchbyScore.remove(new SetEntry(member, score));
        return true;
    }

    public synchronized int addGeo(double score, String member, double longitude, double latitude) {
        validateMember(member);

        if (!Double.isFinite(score))
            throw new IllegalArgumentException("Invalid geographical score");

        if (!Double.isFinite(longitude) || longitude < -180 || longitude > 180)
            throw new IllegalArgumentException("Invalid longitude");

        if (!Double.isFinite(latitude) || latitude < -85.05112878 || latitude > 85.05112878)
            throw new IllegalArgumentException("Invalid latitude");

        Double oldScore = SearchbyName.get(member);
        if (oldScore != null) SearchbyScore.remove(new SetEntry(member, oldScore));

        SearchbyName.put(member, score);
        SearchbyScore.add(new SetEntry(member, score, longitude, latitude));

        return oldScore == null ? 1 : 0;
    }

    public synchronized SetEntry getEntry(String member) {
        validateMember(member);

        Double score = SearchbyName.get(member);
        if (score == null) return null;

        SetEntry entry = SearchbyScore.ceiling(new SetEntry(member, score));

        return entry != null && entry.member().equals(member) ? entry : null;
    }

    private void validateMember(String member) {
        if (member == null) throw new IllegalArgumentException("Member cannot be null");
    }
}