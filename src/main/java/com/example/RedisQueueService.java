package com.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class RedisQueueService implements PriorityQueueService {
    private final String baseUrl;
    private final String token;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final Map<String, InvisibleMessage> invisibleMessages = new ConcurrentHashMap<>();
    private final int visibilityTimeout;

    public RedisQueueService() {
        String propFileName = "config.properties";
        Properties confInfo = new Properties();

        try (InputStream inputStream = getClass().getClassLoader().getResourceAsStream(propFileName)) {
            if (inputStream != null) {
                confInfo.load(inputStream);
            }
        } catch (Exception exception) {
            exception.printStackTrace();
        }

        this.baseUrl = confInfo.getProperty("upstash.redis.rest.url", "https://civil-gator-12631.upstash.io");
        this.token = confInfo.getProperty("upstash.redis.rest.token", "ATFXAAIncDJlNzJhNWZjZjMzOGU0NzhkODJhNDQwOTE2Mzc5NWNjMXAyMTI2MzE");
        this.visibilityTimeout = Integer.parseInt(confInfo.getProperty("visibilityTimeout", "30"));

        if (baseUrl == null || token == null) {
            throw new RuntimeException("Upstash Redis credentials not found. Please set upstash.redis.rest.url and upstash.redis.rest.token in config.properties or use environment variables UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN");
        }
    }

    @Override
    public void push(String queueUrl, String messageBody, int priority) {
        try {
            String queueName = extractQueueName(queueUrl);

            long timestamp = System.currentTimeMillis();
            double score = calculateCompositeScore(priority, timestamp);

            String uniqueMember = timestamp + ":" + messageBody;

            String[] command = {"ZADD", queueName, String.valueOf(score), uniqueMember};
            String requestBody = objectMapper.writeValueAsString(command);

            HttpURLConnection jsonConnection = createJsonConnection();

            try (OutputStream outputStream = jsonConnection.getOutputStream()) {
                byte[] input = requestBody.getBytes(StandardCharsets.UTF_8);
                outputStream.write(input, 0, input.length);
            }

            int responseCode = jsonConnection.getResponseCode();
            if (responseCode == 200) {
                String response = readResponse(jsonConnection);
                System.out.println("Pushed task: " + messageBody + " (priority " + priority + ", timestamp " + timestamp + ", score " + score + ") -> Response: " + response);
            } else {
                throw new RuntimeException("Push failed, code: " + responseCode);
            }
        } catch (Exception exception) {
            throw new RuntimeException("Push failed", exception);
        }
    }

    @Override
    public Message pull(String queueUrl) {
        try {
            cleanupExpiredMessages();

            String queueName = extractQueueName(queueUrl);
            String[] command = {"ZPOPMAX", queueName, "1"};
            String requestBody = objectMapper.writeValueAsString(command);

            HttpURLConnection jsonConnection = createJsonConnection();

            try (OutputStream outputStream = jsonConnection.getOutputStream()) {
                byte[] input = requestBody.getBytes(StandardCharsets.UTF_8);
                outputStream.write(input, 0, input.length);
            }

            int responseCode = jsonConnection.getResponseCode();
            if (responseCode == 200) {
                String response = readResponse(jsonConnection);

                JsonNode responseJson = objectMapper.readTree(response);
                JsonNode result = responseJson.get("result");

                if (result != null && result.isArray() && result.size() >= 2) {
                    String uniqueMember = result.get(0).asText();
                    double score = result.get(1).asDouble();

                    String[] parts = uniqueMember.split(":", 2);
                    long originalTimestamp = Long.parseLong(parts[0]);
                    String originalMessage = parts[1];

                    int priority = extractPriorityFromScore(score);

                    String receiptId = UUID.randomUUID().toString();
                    long visibleFrom = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(visibilityTimeout);

                    invisibleMessages.put(receiptId, new InvisibleMessage(queueName, originalMessage, priority, visibleFrom, originalTimestamp));

                    System.out.println("Pulled task: " + originalMessage + " (priority " + priority + ", timestamp " + originalTimestamp + ", receipt: " + receiptId + ")");

                    return new Message(originalMessage, receiptId);
                }
                return null;
            } else {
                throw new RuntimeException("Pull failed, code: " + responseCode);
            }
        } catch (Exception e) {
            throw new RuntimeException("Pull failed", e);
        }
    }

    @Override
    public void delete(String queueUrl, String receiptId) {
        InvisibleMessage invisibleMessage = invisibleMessages.remove(receiptId);

        if (invisibleMessage != null) {
            System.out.println("Deleted task with receipt: " + receiptId);
        } else {
            System.out.println("Receipt ID not found: " + receiptId);
        }
    }

    private void cleanupExpiredMessages() {
        long currentTime = System.currentTimeMillis();
        List<String> expiredReceiptIds = new ArrayList<>();

        for (Map.Entry<String, InvisibleMessage> invisibleMessageEntry : invisibleMessages.entrySet()) {
            if (invisibleMessageEntry.getValue().visibleFrom <= currentTime) {
                expiredReceiptIds.add(invisibleMessageEntry.getKey());
            }
        }

        for (String receiptId : expiredReceiptIds) {
            InvisibleMessage expiredMessage = invisibleMessages.remove(receiptId);
            if (expiredMessage != null) {
                try {
                    pushWithTimestamp(expiredMessage.queueName, expiredMessage.task, expiredMessage.priority, expiredMessage.originalTimestamp);
                } catch (Exception e) {
                    System.err.println("Failed to return expired message to queue: " + e.getMessage());
                }
            }
        }
    }

    private void pushWithTimestamp(String queueName, String messageBody, int priority, long timestamp) throws Exception {
        double score = calculateCompositeScore(priority, timestamp);
        String uniqueMember = timestamp + ":" + messageBody;

        String[] command = {"ZADD", queueName, String.valueOf(score), uniqueMember};
        String requestBody = objectMapper.writeValueAsString(command);

        HttpURLConnection jsonConnection = createJsonConnection();

        try (OutputStream outputStream = jsonConnection.getOutputStream()) {
            byte[] input = requestBody.getBytes(StandardCharsets.UTF_8);
            outputStream.write(input, 0, input.length);
        }

        int responseCode = jsonConnection.getResponseCode();
        if (responseCode != 200) {
            throw new RuntimeException("Push failed, code: " + responseCode);
        }
    }

    private double calculateCompositeScore(int priority, long timestamp) {
        double timestampPart = -((timestamp % 1_000_000) / 1_000_000.0);
        return priority + timestampPart;
    }

    private int extractPriorityFromScore(double score) {
        return (int) Math.floor(score);
    }

    private HttpURLConnection createJsonConnection() throws Exception {
        HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl).openConnection();
        connection.setRequestMethod("POST");
        connection.setRequestProperty("Authorization", "Bearer " + token);
        connection.setRequestProperty("Content-Type", "application/json");
        connection.setDoOutput(true);

        return connection;
    }

    private String readResponse(HttpURLConnection conn) throws Exception {
        try (InputStream inputStream = conn.getInputStream()) {
            return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private String extractQueueName(String queueUrl) {
        String[] parts = queueUrl.split("/");
        String queueName = parts[parts.length - 1];
        return queueName.isEmpty() && parts.length > 1 ? parts[parts.length - 2] : queueName;
    }

    private static class InvisibleMessage {
        String queueName;
        String task;
        int priority;
        long visibleFrom;
        long originalTimestamp;

        InvisibleMessage(String queueName, String task, int priority, long visibleFrom, long originalTimestamp) {
            this.queueName = queueName;
            this.task = task;
            this.priority = priority;
            this.visibleFrom = visibleFrom;
            this.originalTimestamp = originalTimestamp;
        }
    }
}