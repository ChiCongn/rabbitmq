import com.rabbitmq.client.amqp.*;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;
import java.util.Scanner;
import java.util.UUID;

public class CourseRegistration {
    private static final String COURSE_REGISTERED_EXCHANGE = "course.registered";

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
                app.registerCourse(scanner);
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

        publish(json);

        System.out.println("Course registered successfully!");
        System.out.println("Event ID: " + eventId);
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
