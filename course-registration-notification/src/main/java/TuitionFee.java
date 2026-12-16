import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.concurrent.CountDownLatch;

public class TuitionFee {
    private static final String EXCHANGE_NAME = "course.registered";
    private static final String DEFAULT_QUEUE_NAME = "queue.tuition";
    private static final int PRICE_PER_CREDIT = 500_000;
    private static final Path STATE_FILE = Path.of("tuition_state.txt");

    public static void main(String[] args) throws Exception {
        String queueName = Helper.resolveQueueName(args, DEFAULT_QUEUE_NAME);
        boolean isNaive = Arrays.asList(args).contains("--naive");

        Map<String, Integer> studentBalances = new HashMap<>();
        Set<String> processedEventIds = new HashSet<>();

        if (!isNaive) {
            loadState(studentBalances, processedEventIds);
        }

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

            System.out.println("========== [TuitionService] Waiting for events on " + queueName
                    + (isNaive ? " (NAIVE MODE)" : " (IDEMPOTENT MODE)") + " ==========");

            try (Consumer consumer = connection.consumerBuilder()
                    .queue(queueName)
                    .messageHandler((context, message) -> {
                        String body = new String(message.body(), StandardCharsets.UTF_8);
                        Helper.CourseEvent event = Helper.parse(body);

                        // check idempotency key
                        if (!isNaive && processedEventIds.contains(event.eventId())) {
                            System.out.printf(" [Tuition] IGNORED duplicate event | Student: %s | Course: %s | Event ID: %s%n",
                                    event.studentId(), event.courseCode(), event.eventId());
                            context.accept();
                            return;
                        }

                        int fee = event.credits() * PRICE_PER_CREDIT;
                        int total = studentBalances.merge(event.studentId(), fee, Integer::sum);

                        // save idempotency key and balances
                        if (!isNaive) {
                            processedEventIds.add(event.eventId());
                            saveState(studentBalances, processedEventIds);
                        }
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

    private static void saveState(Map<String, Integer> balances, Set<String> eventIds) {
        List<String> lines = new ArrayList<>();
        balances.forEach((student, amount) -> lines.add("BALANCE:" + student + ":" + amount));
        eventIds.forEach(id -> lines.add("EVENT:" + id));
        try {
            Files.write(STATE_FILE, lines, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            System.err.println("Failed to save state: " + e.getMessage());
        }
    }

    private static void loadState(Map<String, Integer> balances, Set<String> eventIds) {
        if (!Files.exists(STATE_FILE)) return;
        try {
            for (String line : Files.readAllLines(STATE_FILE, StandardCharsets.UTF_8)) {
                if (line.startsWith("BALANCE:")) {
                    String[] parts = line.split(":", 3);
                    balances.put(parts[1], Integer.parseInt(parts[2]));
                } else if (line.startsWith("EVENT:")) {
                    eventIds.add(line.substring("EVENT:".length()));
                }
            }
            System.out.println(" [Tuition] Loaded " + eventIds.size() + " processed event IDs from state file.");
        } catch (IOException e) {
            System.err.println("Failed to load state: " + e.getMessage());
        }
    }
}
