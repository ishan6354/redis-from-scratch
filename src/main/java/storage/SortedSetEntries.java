package storage;
import java.util.*;

public class SortedSetEntries {

    private final Map<String, Double> byName = new HashMap<>();

    private final TreeSet<SetEntry> byScore = new TreeSet<>(
            Comparator.comparingDouble(SetEntry::score)
                    .thenComparing(SetEntry::member)
    );

    public int add(double score, String member) {

        Double oldScore = byName.get(member);

        // Update existing member
        if (oldScore != null) {
            byScore.remove(new SetEntry(member, oldScore));

            byName.put(member, score);
            byScore.add(new SetEntry(member, score));
            return 0;
        }

        // Insert new member
        byName.put(member, score);
        byScore.add(new SetEntry(member, score));

        return 1;
    }

    public Double getScore(String member) {
        return byName.get(member);
    }

    public int size() {
        return byName.size();
    }

    public boolean remove(String member) {
        Double score = byName.remove(member);

        if (score == null) {
            return false;
        }

        byScore.remove(new SetEntry(member, score));

        return true;
    }

    public List<SetEntry> getAll() {
        return new ArrayList<>(byScore);
    }
}