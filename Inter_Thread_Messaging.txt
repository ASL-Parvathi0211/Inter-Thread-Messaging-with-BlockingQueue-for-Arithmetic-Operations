# How can a producer thread send arithmetic tasks to a consumer thread using a BlockingQueue, and how does the consumer process each message by performing add or multiply operations until it receives a termination signal?

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

class Message {
    String operation;
    int value;

    public Message(String operation, int value) {
        this.operation = operation;
        this.value = value;
    }
}

class AddCalculation {
    public static int add(int value) {
        return value + 10;
    }
}

class MultiplyCalculation {
    public static int multiply(int value) {
        return value * 10;
    }
}

class MessageSender implements Runnable {
    private BlockingQueue<Message> queue;

    public MessageSender(BlockingQueue<Message> queue) {
        this.queue = queue;
    }

    @Override
    public void run() {
        try {
            // Sending messages to the queue
            queue.put(new Message("add", 4));
            queue.put(new Message("multiply", 1));
            queue.put(new Message("multiply", 8));
            queue.put(new Message("add", 2));
            queue.put(new Message("add", 3));
            queue.put(new Message("add", 99));
            queue.put(new Message("multiply", 53));
            queue.put(new Message("end", 0)); // Ending the communication
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

class MessageReceiver implements Runnable {
    private BlockingQueue<Message> queue;

    public MessageReceiver(BlockingQueue<Message> queue) {
        this.queue = queue;
    }

    @Override
    public void run() {
        while (true) {
            try {
                // Receiving messages from the queue
                Message message = queue.take();

                // Checking for the end message to terminate the loop
                if (message.operation.equals("end")) {
                    break;
                }

                // Performing calculations based on the message type
                if (message.operation.equals("add")) {
                    int result = AddCalculation.add(message.value);
                    System.out.println("Received: (" + message.operation + ", " + message.value + ")");
                    System.out.println("Result: " + result);
                } else if (message.operation.equals("multiply")) {
                    int result = MultiplyCalculation.multiply(message.value);
                    System.out.println("Received: (" + message.operation + ", " + message.value + ")");
                    System.out.println("Result: " + result);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}

class MessageQueueConnector {
    public static void main(String[] args) {
        BlockingQueue<Message> queue = new ArrayBlockingQueue<>(3);

        // Creating a producer thread to send messages to the queue
        Thread producerThread = new Thread(new MessageSender(queue));

        // Creating a consumer thread to receive and process messages from the queue
        Thread consumerThread = new Thread(new MessageReceiver(queue));

        producerThread.start();
        consumerThread.start();
    }
}