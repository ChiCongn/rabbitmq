import com.rabbitmq.client.amqp.*;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;
import java.util.UUID;

public class CourseRegistration {
    private static final String COURSE_REGISTERED_EXCHANGE = "course.registered";

    private final List<String> sentEvents = new ArrayList<>();

    private final Publisher publisher;

    public CourseRegistration(Connection connection) {
        this.publisher = connection.publisherBuilder()
                .exchange(COURSE_REGISTERED_EXCHANGE)
                .build();
    }

    public static void main(String[] args) {
        Environment environment = new AmqpEnvironmentBuilder()
                .connectionSettings()
                .uri("amqp://guest:guest@localhost:5672/%2f")
                .environmentBuilder()
                .build();

        Connection connection = environment.connectionBuilder().build();

        // declare a fanout exchange.
        try (Management management = connection.management()) {
            management.exchange(COURSE_REGISTERED_EXCHANGE)
                    .type(Management.ExchangeType.FANOUT)
                    .declare();
        } catch (Exception e) {
            System.out.println();
        }

        CourseRegistration app = new CourseRegistration(connection);

        try (Scanner scanner = new Scanner(System.in)) {
            while (true) {
                System.out.println("\n===== COURSE REGISTRATION =====");
                System.out.println("1. Register course");
                System.out.println("2. Resend notification");
                System.out.println("0. Exit");

                String choice = scanner.nextLine().trim();

                switch (choice) {
                    case "1" -> app.registerCourse(scanner);
                    case "2" -> app.resendEvent(scanner);
                    case "0" -> {
                        return;
                    }
                    default -> System.out.println("Invalid selection.");
                }
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void registerCourse(Scanner scanner) {
        System.out.print("Student ID: ");
        String studentId = scanner.nextLine().trim();

        System.out.print("Course code: ");
        String courseCode = scanner.nextLine().trim();

        System.out.print("Credits: ");
        int credits = Integer.parseInt(scanner.nextLine().trim());

        String eventId = UUID.randomUUID().toString();

        String json = String.format(
                """
                        {
                            "eventId": "%s",
                            "studentId": "%s",
                            "courseCode": "%s",
                            "credits": %d
                        }
                        """,
                eventId, studentId, courseCode, credits
        );

        sentEvents.add(json);
        publish(json);

        System.out.println("Course registered successfully!");
        System.out.println("Event ID: " + eventId);
    }

    private void resendEvent(Scanner scanner) {
        if (sentEvents.isEmpty()) {
            System.out.println("No previous events available.");
            return;
        }

        for (int i = 0; i < sentEvents.size(); i++) {
            System.out.printf("%d. %s%n", i + 1, sentEvents.get(i));
        }

        System.out.print("Select event index to resend (e.g. 1): ");

        int index = Integer.parseInt(scanner.nextLine().trim()) - 1;

        if (index < 0 || index >= sentEvents.size()) {
            System.out.println("Invalid event selection.");
            return;
        }

        publish(sentEvents.get(index));
        System.out.println("Event resent successfully.");
    }

    private void publish(String json) {
        Message message = publisher.message(json.getBytes(StandardCharsets.UTF_8));
        publisher.publish(message, context -> {
            if (context.status() != Publisher.Status.ACCEPTED) {
                System.err.println("Failed to publish message: " + context.status());
            }
        });
    }


}
