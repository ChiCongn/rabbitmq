import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;

public class ReceiveLogs {
    private static final String EXCHANGE_NAME = "logs";

    public static void main(String[] args) {
        Environment environment = new AmqpEnvironmentBuilder()
                .connectionSettings()
                .uri("amqp://guest:guest@localhost:5672/%2f")
                .environmentBuilder().build();

        Connection connection = environment.connectionBuilder().build();
        String queueName = "";

        // declare an exchange and create temporary queue (exclusive, auto delete) and Bind
        try (Management management = connection.management()) {
            management.exchange(EXCHANGE_NAME).type(Management.ExchangeType.FANOUT).declare();

            // create temporary queue (do not pass name, server automatically generate random name
            Management.QueueInfo queueInfo = management.queue()
                    .exclusive(true)
                    .autoDelete(true)
                    .declare();

            queueName = queueInfo.name();

            // Bind queue to fanout exchange
            management.binding()
                    .sourceExchange(EXCHANGE_NAME)
                    .destinationQueue(queueName)
                    .bind();
        }
        System.out.println(" [*] Waiting for messages. To exit press CTRL+C");

        // create consumer listens temporary queue
        try (Consumer consumer = connection.consumerBuilder().queue(queueName)
                .messageHandler((context, message) -> {
                    String body = new String(message.body(), StandardCharsets.UTF_8);
                    System.out.println(" [x] Received '" + body + "'");
                    // confirm received message
                    context.accept();
                })
                .build()) {
            new CountDownLatch(1).await();
        } catch (Exception e) {
            System.out.println("Catch an exception in consummer");
        }
    }
}
