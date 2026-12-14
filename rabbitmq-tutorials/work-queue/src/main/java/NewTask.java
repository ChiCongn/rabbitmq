import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Publisher;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;


public class NewTask {
    private static final String TASK_QUEUE_NAME = "hello";

    public static void main(String[] args) throws Exception {
        Environment environment = new AmqpEnvironmentBuilder()
                .connectionSettings()
                .uri("amqp://guest:guest@localhost:5672/%2f")
                .environmentBuilder()
                .build();

        Connection connection = environment.connectionBuilder().build();

        connection.management().queue(TASK_QUEUE_NAME).quorum().queue().declare();

        try (Publisher publisher = connection.publisherBuilder().queue(TASK_QUEUE_NAME).build()) {
            String message = String.join(" ", args);
            CountDownLatch latch = new CountDownLatch(1);

            publisher.publish(
                    publisher.message(message.getBytes(StandardCharsets.UTF_8)),
                    context -> {
                        if (context.status() == Publisher.Status.ACCEPTED) {
                            System.out.println("[ACCEPTED]");
                        }
                        latch.countDown();
                    }
            );
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for publish outcome");
            }
        }

    }
}
