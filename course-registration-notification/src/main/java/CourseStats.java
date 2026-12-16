import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

public class CourseStats {
    private static final String EXCHANGE_NAME = "course.registered";
    private static final String DEFAULT_QUEUE_NAME = "queue.stats";

    public static void main(String[] args) throws Exception {
        String queueName = Helper.resolveQueueName(args, DEFAULT_QUEUE_NAME);

        Map<String, Set<String>> courseEnrollments = new HashMap<>();
        Set<String> processedEventIds = new HashSet<>();

        Environment environment = new AmqpEnvironmentBuilder()
                .connectionSettings()
                .uri("amqp://guest:guest@localhost:5672/%2f")
                .environmentBuilder()
                .build();

        try (Connection connection = environment.connectionBuilder().build()) {

            try (Management management = connection.management()) {
                management.exchange(EXCHANGE_NAME).type(Management.ExchangeType.FANOUT).declare();
                management.queue(queueName).declare();
                management.binding()
                        .sourceExchange(EXCHANGE_NAME)
                        .destinationQueue(queueName)
                        .bind();
            }

            System.out.println("========== [CourseStatsService] Waiting for events on " + queueName + " ==========");

            try (Consumer consumer = connection.consumerBuilder()
                    .queue(queueName)
                    .messageHandler((context, message) -> {
                        String body = new String(message.body(), StandardCharsets.UTF_8);
                        Helper.CourseEvent event = Helper.parse(body);

                        if (!processedEventIds.add(event.eventId())) {
                            System.out.printf(" [Stats] Duplicate event %s ignored.%n", event.eventId());
                            context.accept();
                            return;
                        }

                        Set<String> students = courseEnrollments.computeIfAbsent(
                                event.courseCode(), k -> new HashSet<>());
                        students.add(event.studentId());

                        System.out.printf(
                                " [Stats] Course: %s | New student: %s | Total enrolled: %d | Students: %s | Event ID: %s%n",
                                event.courseCode(),
                                event.studentId(),
                                students.size(),
                                students,
                                event.eventId()
                        );

                        context.accept();
                    })
                    .build()) {
                new CountDownLatch(1).await();
            }
        }
    }
}