import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Helper {
    public record CourseEvent(String eventId, String studentId, String courseCode, int credits) {
    }

    public static String resolveQueueName(String[] args, String defaultQueueName) {
        for (int i = 0; i < args.length - 1; i++) {
            if ("--queue".equals(args[i]) && !args[i + 1].isBlank()) {
                return args[i + 1].trim();
            }
        }
        return defaultQueueName;
    }

    public static CourseEvent parse(String json) {
        String eventId = extractString(json, "eventId");
        String studentId = extractString(json, "studentId");
        String courseCode = extractString(json, "courseCode");
        int credits = Integer.parseInt(extractNumber(json, "credits"));
        return new CourseEvent(eventId, studentId, courseCode, credits);
    }

    private static String extractString(String json, String key) {
        Matcher m = Pattern.compile("\"" + key + "\"\\s*:\\s*\"([^\"]+)\"").matcher(json);
        return m.find() ? m.group(1) : "";
    }

    private static String extractNumber(String json, String key) {
        Matcher m = Pattern.compile("\"" + key + "\"\\s*:\\s*(\\d+)").matcher(json);
        return m.find() ? m.group(1) : "0";
    }
}
