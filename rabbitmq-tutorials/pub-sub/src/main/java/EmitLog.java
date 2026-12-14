import com.rabbitmq.client.amqp.*;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.nio.charset.StandardCharsets;

public class EmitLog {
    private static final String EXCHANGE_NAME = "logs";

    public static void main(String[] args) throws Exception {
        Environment environment = new AmqpEnvironmentBuilder()
                .connectionSettings()
                .uri("amqp://guest:guest@localhost:5672/%2f")
                .environmentBuilder()
                .build();

        Connection connection = environment.connectionBuilder().build();

        // declare a fanout exchange.
        try (Management management = connection.management()) {
            management.exchange(EXCHANGE_NAME)
                    .type(Management.ExchangeType.FANOUT)
                    .declare();
        }

        // create publisher point to Exchange
        try (Publisher publisher = connection.publisherBuilder().exchange(EXCHANGE_NAME).build()) {
            String body = args.length < 1 ? "info: Hello World!" : String.join(" ", args);

            // create and send message
            Message message = publisher.message(body.getBytes(StandardCharsets.UTF_8));
            publisher.publish(message, context -> {
                if (context.status() == Publisher.Status.ACCEPTED) {
                    System.out.println(" [x] Sent '" + message + "'");
                }
            });

            System.out.println(" [x] Sent body '" + body + "'");
        }
    }
}
