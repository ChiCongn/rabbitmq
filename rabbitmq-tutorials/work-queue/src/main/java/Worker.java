import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;

public class Worker {

    private static final String TASK_QUEUE_NAME = "hello";

    public static void main(String[] args) throws Exception {
        Environment environment = new AmqpEnvironmentBuilder()
                .connectionSettings()
                .uri("amqp://guest:guest@localhost:5672/%2f")
                .environmentBuilder().build();

        Connection connection = environment.connectionBuilder().build();

        connection.management().queue(TASK_QUEUE_NAME).quorum().queue().declare();
        System.out.println(" [*] Waiting for messages. To exit press Ctrl+C");

        Consumer consumer = connection.consumerBuilder()
                .queue(TASK_QUEUE_NAME)
                .initialCredits(1)
                .messageHandler(((context, message) -> {
                    String text = new String(message.body(), StandardCharsets.UTF_8);
                    System.out.println(" [x] Received '" + text + "'");

                    try {
                        doWork(text);
                    } catch (InterruptedException e) {
                        System.out.println("Interruption Exception!");
                    } finally {
                        System.out.println(" [X] Done");
                        context.accept();
                    }
                })).build();

        new CountDownLatch(1).await();
    }

    private static void doWork(String task) throws InterruptedException {
        for (char ch : task.toCharArray()) {
            if (ch == '.') {
                Thread.sleep(1000);
            }
        }
    }
}
