package com.example;

import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.*;

public class RedisQueueServiceTest {
    private RedisQueueService redisQueue;
    private static final String TEST_QUEUE = "https://queue.example.com/test-queue";

    @Before
    public void setUp() {
        redisQueue = new RedisQueueService();
        cleanupQueue();
    }

    private void cleanupQueue() {
        Message message;
        int maxCleanup = 100;
        int count = 0;

        while (count < maxCleanup) {
            message = redisQueue.pull(TEST_QUEUE);
            if (message == null) {
                break;
            }
            count++;
        }

        if (count >= maxCleanup) {
            System.out.println("Warning: Queue cleanup hit maximum limit of " + maxCleanup + " messages");
        }
    }

    @Test
    public void testPushMessage() {
        try {
            redisQueue.push(TEST_QUEUE, "test message", 1);
        } catch (Exception e) {
            fail("Push should not throw an exception: " + e.getMessage());
        }
    }

    @Test
    public void testPushAndPullMessage() {
        redisQueue.push(TEST_QUEUE, "test message body", 5);

        Message message = redisQueue.pull(TEST_QUEUE);

        assertNotNull(message);
        assertEquals("test message body", message.getBody());
        assertNotNull(message.getReceiptId());
    }

    @Test
    public void testPullFromEmptyQueue() {
        Message message = redisQueue.pull(TEST_QUEUE);
        assertNull(message);
    }

    @Test
    public void testDeleteMessage() {
        redisQueue.push(TEST_QUEUE, "message to delete", 3);
        Message message = redisQueue.pull(TEST_QUEUE);
        assertNotNull(message);

        try {
            redisQueue.delete(TEST_QUEUE, message.getReceiptId());
        } catch (Exception e) {
            fail("Delete should not throw an exception: " + e.getMessage());
        }
    }

    @Test
    public void testDeleteWithInvalidReceipt() {
        try {
            redisQueue.delete(TEST_QUEUE, "invalid-receipt-id");
        } catch (Exception e) {
            fail("Delete with invalid receipt should not throw an exception: " + e.getMessage());
        }
    }

    @Test
    public void testMessagePriorityOrder() {
        redisQueue.push(TEST_QUEUE, "low priority", 1);
        redisQueue.push(TEST_QUEUE, "high priority", 10);
        redisQueue.push(TEST_QUEUE, "medium priority", 5);

        Message firstMessage = redisQueue.pull(TEST_QUEUE);
        assertNotNull(firstMessage);
        assertEquals("high priority", firstMessage.getBody());

        Message secondMessage = redisQueue.pull(TEST_QUEUE);
        assertNotNull(secondMessage);
        assertEquals("medium priority", secondMessage.getBody());

        Message thirdMessage = redisQueue.pull(TEST_QUEUE);
        assertNotNull(thirdMessage);
        assertEquals("low priority", thirdMessage.getBody());
    }

    @Test
    public void testFIFOOrderForSamePriority() throws InterruptedException {
        redisQueue.push(TEST_QUEUE, "first message", 5);

        Thread.sleep(10);
        redisQueue.push(TEST_QUEUE, "second message", 5);

        Thread.sleep(10);
        redisQueue.push(TEST_QUEUE, "third message", 5);

        Message msg1 = redisQueue.pull(TEST_QUEUE);
        Message msg2 = redisQueue.pull(TEST_QUEUE);
        Message msg3 = redisQueue.pull(TEST_QUEUE);

        assertNotNull(msg1);
        assertNotNull(msg2);
        assertNotNull(msg3);

        assertEquals("first message", msg1.getBody());
        assertEquals("second message", msg2.getBody());
        assertEquals("third message", msg3.getBody());
    }

    @Test
    public void testMixedPriorityAndFIFOOrder() throws InterruptedException {
        redisQueue.push(TEST_QUEUE, "first priority 3", 3);
        Thread.sleep(10);
        redisQueue.push(TEST_QUEUE, "priority 5", 5);
        Thread.sleep(10);
        redisQueue.push(TEST_QUEUE, "second priority 3", 3);
        Thread.sleep(10);
        redisQueue.push(TEST_QUEUE, "priority 1", 1);

        Message msg1 = redisQueue.pull(TEST_QUEUE);
        Message msg2 = redisQueue.pull(TEST_QUEUE);
        Message msg3 = redisQueue.pull(TEST_QUEUE);
        Message msg4 = redisQueue.pull(TEST_QUEUE);

        assertEquals("priority 5", msg1.getBody());
        assertEquals("first priority 3", msg2.getBody());
        assertEquals("second priority 3", msg3.getBody());
        assertEquals("priority 1", msg4.getBody());
    }

    @Test
    public void testMessageWithReceiptId() {
        redisQueue.push(TEST_QUEUE, "test message", 2);
        Message message = redisQueue.pull(TEST_QUEUE);

        assertNotNull(message);
        assertNotNull(message.getReceiptId());
        assertFalse(message.getReceiptId().isEmpty());
    }

    @Test
    public void testQueueNameExtraction() {
        String queueUrl = "https://queue.service.com/my-queue";
        try {
            redisQueue.push(queueUrl, "test", 1);
        } catch (Exception e) {
            fail("Push with custom queue URL should not throw an exception: " + e.getMessage());
        }
    }

    @Test
    public void testVisibilityTimeout() throws InterruptedException {
        redisQueue.push(TEST_QUEUE, "test message", 1);

        Message message1 = redisQueue.pull(TEST_QUEUE);
        assertNotNull(message1);
        Message message2 = redisQueue.pull(TEST_QUEUE);
        assertNull(message2);

    }
}