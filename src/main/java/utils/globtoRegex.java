package utils;

import java.util.regex.Pattern;

public class globtoRegex {

    public static String globToRegex(String glob) {
        StringBuilder regex = new StringBuilder("(?s)^");

        for (int i = 0; i < glob.length(); i++) {
            char c = glob.charAt(i);

            switch (c) {
                case '*' -> regex.append(".*");
                case '?' -> regex.append(".");
                default -> regex.append(Pattern.quote(String.valueOf(c)));
            }
        }

        return regex.append("$").toString();
    }
}