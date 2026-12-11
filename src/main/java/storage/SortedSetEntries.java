package storage;
import java.util.*;

public class SortedSetEntries {

    private final Map<String, Double> SearchbyName = new HashMap<>();

    private final TreeSet<SetEntry> SearchbyScore = new TreeSet<>(
            Comparator.comparingDouble(SetEntry::score)
                    .thenComparing(SetEntry::member)
    );

    public int add(double score, String member) {
        Double oldScore = SearchbyName.get(member);

        if (oldScore != null) {
            SearchbyScore.remove(new SetEntry(member, oldScore));
        }

        SearchbyName.put(member, score);

        SearchbyScore.add(new SetEntry(member, score));

        return oldScore == null ? 1 : 0;
    }

    public Double getScore(String member) {
        return SearchbyName.get(member);
    }

    public int size() {
        return SearchbyName.size();
    }

    public Integer rank(String member) {

        int rank = 0;

        for (SetEntry entry : SearchbyScore) {

            if (entry.member().equals(member)) {
                return rank;
            }

            rank++;
        }

        return null;
    }

    public List<String> range(int start, int stop) {

        List<String> result = new ArrayList<>();

        int size = SearchbyScore.size();
        if (start < 0) {
            start = size + start;
        }

        if (stop < 0) {
            stop = size + stop;
        }
        start = Math.max(start, 0);
        stop = Math.min(stop, size - 1);

        if (start > stop || start >= size) {
            return result;
        }

        int index = 0;

        for (SetEntry entry : SearchbyScore) {

            if (index >= start && index <= stop) {
                result.add(entry.member());
            }

            if (index > stop) {
                break;
            }

            index++;
        }

        return result;
    }

    public boolean remove(String member) {
        Double score = SearchbyName.remove(member);

        if (score == null) {
            return false;
        }
        SearchbyScore.remove(new SetEntry(member, score));
        return true;
    }

    public int addGeo(
            double score,
            String member,
            double longitude,
            double latitude
    ) {
        Double oldScore = SearchbyName.get(member);

        if (oldScore != null) {
            SearchbyScore.remove(new SetEntry(member, oldScore));
        }

        SearchbyName.put(member, score);

        SearchbyScore.add(
                new SetEntry(member, score, longitude, latitude)
        );

        return oldScore == null ? 1 : 0;
    }

    public SetEntry getEntry(String member) {
        Double score = SearchbyName.get(member);

        if (score == null) {
            return null;
        }

        SetEntry entry = SearchbyScore.ceiling(
                new SetEntry(member, score)
        );

        if (entry == null || !entry.member().equals(member)) {
            return null;
        }

        return entry;
    }
}