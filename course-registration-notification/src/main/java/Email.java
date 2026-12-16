import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;

public class Email {
    private static final String EXCHANGE_NAME = "course.registered";
    private static final String DEFAULT_QUEUE_NAME = "queue.email";

    public static void main(String[] args) throws Exception {
        String queueName = Helper.resolveQueueName(args, DEFAULT_QUEUE_NAME);
        Environment environment = new AmqpEnvironmentBuilder()
                .connectionSettings()
                .uri("amqp://guest:guest@localhost:5672/%2f")
                .environmentBuilder()
                .build();

        try (environment;
             Connection connection = environment.connectionBuilder().build()) {

            try (Management management = connection.management()) {
                management.exchange(EXCHANGE_NAME).type(Management.ExchangeType.FANOUT).declare();
                management.queue(queueName).declare();

                management.binding()
                        .sourceExchange(EXCHANGE_NAME)
                        .destinationQueue(queueName)
                        .bind();
            }

            System.out.println("========== [EmailService] Waiting for events on " + queueName + " ==========");

            try (Consumer consumer = connection.consumerBuilder()
                    .queue(queueName)
                    .messageHandler((context, message) -> {
                        String body = new String(message.body(), StandardCharsets.UTF_8);
                        Helper.CourseEvent event = Helper.parse(body);

                        System.out.printf(
                                " [Email] Sent confirmation email | Student: %s | Course: %s | Credits: %d | Event ID: %s%n",
                                event.studentId(),
                                event.courseCode(),
                                event.credits(),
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
