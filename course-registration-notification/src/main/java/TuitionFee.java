import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

public class TuitionFee {
    private static final String EXCHANGE_NAME = "course.registered";
    private static final String DEFAULT_QUEUE_NAME = "queue.tuition";
    private static final int PRICE_PER_CREDIT = 500_000;

    public static void main(String[] args) throws Exception {
        String queueName = Helper.resolveQueueName(args, DEFAULT_QUEUE_NAME);
        Map<String, Integer> studentBalances = new HashMap<>();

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

            System.out.println("========== [TuitionService] Waiting for events on " + queueName + " ==========");

            try (Consumer consumer = connection.consumerBuilder()
                    .queue(queueName)
                    .messageHandler((context, message) -> {
                        String body = new String(message.body(), StandardCharsets.UTF_8);
                        Helper.CourseEvent event = Helper.parse(body);

                        int fee = event.credits() * PRICE_PER_CREDIT;
                        int total = studentBalances.merge(event.studentId(), fee, Integer::sum);

                        System.out.printf(
                                " [Tuition] Calculated tuition | Student: %s | Course: %s | Credits: %d | Fee: %,d VND | Total due: %,d VND | Event ID: %s%n",
                                event.studentId(),
                                event.courseCode(),
                                event.credits(),
                                fee,
                                total,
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
