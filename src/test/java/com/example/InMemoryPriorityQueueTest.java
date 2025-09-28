package com.example;

import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.PriorityBlockingQueue;

import static org.junit.Assert.*;

public class InMemoryPriorityQueueTest {

    private InMemoryPriorityQueueService queueService;
    private final String TEST_QUEUE_URL = "test-queue";
    private final String TEST_MESSAGE_BODY = "test message";

    @Before
    public void setUp() {
        queueService = new InMemoryPriorityQueueService();
    }

    @Test
    public void testPushMessageToNewQueue() {
        queueService.push(TEST_QUEUE_URL, TEST_MESSAGE_BODY, 5);

        assertTrue(queueService.queues.containsKey(TEST_QUEUE_URL));
        assertFalse(queueService.queues.get(TEST_QUEUE_URL).isEmpty());
        assertEquals(1, queueService.queues.get(TEST_QUEUE_URL).size());
    }

    @Test
    public void testPushMultipleMessageToSameQueue() {
        queueService.push(TEST_QUEUE_URL, "message1", 1);
        queueService.push(TEST_QUEUE_URL, "message2", 5);
        queueService.push(TEST_QUEUE_URL, "message3", 3);

        assertEquals(3, queueService.queues.get(TEST_QUEUE_URL).size());
    }

    @Test
    public void testPushMessagesToMultipleQueues() {
        String queue1 = "queue1";
        String queue2 = "queue2";

        queueService.push(queue1, "message1", 1);
        queueService.push(queue2, "message2", 2);

        assertTrue(queueService.queues.containsKey(queue1));
        assertTrue(queueService.queues.containsKey(queue2));
        assertEquals(1, queueService.queues.get(queue1).size());
        assertEquals(1, queueService.queues.get(queue2).size());
    }

    @Test
    public void testPullFromNonExistentQueue() {
        Message result = queueService.pull("non-existent-queue");

        assertNull(result);
    }

    @Test
    public void testPullFromEmptyQueue() {
        queueService.queues.put(TEST_QUEUE_URL, new PriorityBlockingQueue<>());
        Message result = queueService.pull(TEST_QUEUE_URL);

        assertNull(result);
    }

    @Test
    public void testPullVisibleMessage() {
        queueService.push(TEST_QUEUE_URL, TEST_MESSAGE_BODY, 5);

        Message result = queueService.pull(TEST_QUEUE_URL);

        assertNotNull(result);
        assertEquals(TEST_MESSAGE_BODY, result.getBody());
        assertNotNull(result.getReceiptId());
    }

    @Test
    public void testPullPriorityOrdering() {
        queueService.push(TEST_QUEUE_URL, "low priority", 1);
        queueService.push(TEST_QUEUE_URL, "high priority", 10);
        queueService.push(TEST_QUEUE_URL, "medium priority", 5);

        Message result1 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result1);
        assertEquals("high priority", result1.getBody());

        Message result2 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result2);
        assertEquals("medium priority", result2.getBody());

        Message result3 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result3);
        assertEquals("low priority", result3.getBody());
    }

    @Test
    public void testPriorityOrderingWithSamePriorityFIFO() throws InterruptedException {
        queueService.push(TEST_QUEUE_URL, "first message", 5);

        Thread.sleep(1);
        queueService.push(TEST_QUEUE_URL, "second message", 5);

        Thread.sleep(1);
        queueService.push(TEST_QUEUE_URL, "third message", 5);

        Thread.sleep(1);
        queueService.push(TEST_QUEUE_URL, "fourth message", 5);

        Message result1 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result1);
        assertEquals("first message", result1.getBody());

        Message result2 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result2);
        assertEquals("second message", result2.getBody());

        Message result3 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result3);
        assertEquals("third message", result3.getBody());

        Message result4 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result4);
        assertEquals("fourth message", result4.getBody());
    }

    @Test
    public void testMixedPriorityAndCreationTimeOrdering() throws InterruptedException {
        queueService.push(TEST_QUEUE_URL, "medium-1", 5);
        Thread.sleep(1);

        queueService.push(TEST_QUEUE_URL, "high-1", 10);
        Thread.sleep(1);

        queueService.push(TEST_QUEUE_URL, "medium-2", 5);
        Thread.sleep(1);

        queueService.push(TEST_QUEUE_URL, "high-2", 10);
        Thread.sleep(1);

        queueService.push(TEST_QUEUE_URL, "low-1", 1);


        Message result1 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result1);
        assertEquals("high-1", result1.getBody());

        Message result2 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result2);
        assertEquals("high-2", result2.getBody());

        Message result3 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result3);
        assertEquals("medium-1", result3.getBody());

        Message result4 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result4);
        assertEquals("medium-2", result4.getBody());

        Message result5 = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result5);
        assertEquals("low-1", result5.getBody());
    }

    @Test
    public void testPullSetsVisibilityTimeout() {
        queueService.push(TEST_QUEUE_URL, TEST_MESSAGE_BODY, 5);

        Message result = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(result);

        assertEquals(1, queueService.queues.get(TEST_QUEUE_URL).size());
    }

    @Test
    public void testPullInvisibleMessage() throws InterruptedException {
        queueService.push(TEST_QUEUE_URL, TEST_MESSAGE_BODY, 5);

        Message firstPull = queueService.pull(TEST_QUEUE_URL);
        assertNotNull(firstPull);

        Message secondPull = queueService.pull(TEST_QUEUE_URL);
        assertNull(secondPull);
    }

    @Test
    public void testDeleteMessageWithValidReceiptId() {
        queueService.push(TEST_QUEUE_URL, TEST_MESSAGE_BODY, 5);
        Message pulledMessage = queueService.pull(TEST_QUEUE_URL);

        assertNotNull(pulledMessage);
        assertEquals(1, queueService.queues.get(TEST_QUEUE_URL).size());

        queueService.delete(TEST_QUEUE_URL, pulledMessage.getReceiptId());

        assertTrue(queueService.queues.get(TEST_QUEUE_URL).isEmpty());
    }

    @Test
    public void testDeleteMessageWithInvalidReceiptId() {
        queueService.push(TEST_QUEUE_URL, TEST_MESSAGE_BODY, 5);
        Message pulledMessage = queueService.pull(TEST_QUEUE_URL);

        assertNotNull(pulledMessage);
        assertEquals(1, queueService.queues.get(TEST_QUEUE_URL).size());

        queueService.delete(TEST_QUEUE_URL, "wrong-receipt-id");

        assertEquals(1, queueService.queues.get(TEST_QUEUE_URL).size());
    }

    @Test
    public void testDeleteFromNonExistentQueue() {
        try {
            queueService.delete("non-existent-queue", "some-receipt-id");
        } catch (Exception e) {
            fail("Delete from non-existent queue should not throw exception");
        }
    }

    @Test
    public void testDeleteVisibleMessage() {
        queueService.push(TEST_QUEUE_URL, TEST_MESSAGE_BODY, 5);

        queueService.delete(TEST_QUEUE_URL, "some-receipt-id");

        assertEquals(1, queueService.queues.get(TEST_QUEUE_URL).size());
    }
}
