import com.rabbitmq.client.*;

public class Consumer {

    private static final String EXCHANGE = "ex.logistica";

    public static void main(String[] args) throws Exception {

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("broker-rabbitmq");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.exchangeDeclare(EXCHANGE, "topic");

        criarFila(channel, "q.prioridade", "expresso.#");
        criarFila(channel, "q.regional.sul", "*.sul");
        criarFila(channel, "q.regional.norte", "*.norte");
        criarFila(channel, "q.regional.leste", "*.leste");
        criarFila(channel, "q.regional.oeste", "*.oeste");
        criarFila(channel, "q.auditoria", "#");

        consumir(channel, "q.prioridade");
        consumir(channel, "q.regional.sul");
        consumir(channel, "q.regional.norte");
        consumir(channel, "q.regional.leste");
        consumir(channel, "q.regional.oeste");
        consumir(channel, "q.auditoria");

        System.out.println("Consumidores ativos...");
    }

    static void criarFila(Channel channel, String fila, String bind) throws Exception {
        channel.queueDeclare(fila, true, false, false, null);
        channel.queueBind(fila, EXCHANGE, bind);
    }

    static void consumir(Channel channel, String fila) throws Exception {

        DeliverCallback callback = (tag, entrega) -> {
            String msg = new String(entrega.getBody(), "UTF-8");
            System.out.println("Fila " + fila + " recebeu: " + msg);
        };

        channel.basicConsume(fila, true, callback, tag -> {});
    }
}