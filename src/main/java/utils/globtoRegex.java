package utils;

import java.util.regex.Pattern;

public class globtoRegex {

    public static String globToRegex(String glob) {
        StringBuilder regex = new StringBuilder();
        regex.append("^");

        for (int i = 0; i < glob.length(); i++) {
            char c = glob.charAt(i);

            switch (c) {
                case '*':
                    regex.append(".*");
                    break;

                case '?':
                    regex.append(".");
                    break;

                default:
                    regex.append(Pattern.quote(String.valueOf(c)));
            }
        }

        regex.append("$");

        return regex.toString();
    }
}
