public class Application {

    public static void main(String[] args) {
        new Thread(() -> MessageProducer.main(args), "message-producer").start();
        new Thread(() -> MessageConsumer.main(args), "single-message-consumer").start();
    }
}
