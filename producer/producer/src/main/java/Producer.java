import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

public class Producer {

    private static final String EXCHANGE = "ex.logistica";

    public static void main(String[] args) throws Exception {

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("broker-rabbitmq");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        channel.exchangeDeclare(EXCHANGE, "topic");

        String routingKey = "expresso.sul";
        String mensagem = "Entrega urgente para Sul";

        channel.basicPublish(EXCHANGE, routingKey, null, mensagem.getBytes());

        System.out.println("Mensagem enviada com sucesso!");

        channel.close();
        connection.close();
    }
}