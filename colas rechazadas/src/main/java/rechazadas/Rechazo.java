
	package rechazadas;

	import com.rabbitmq.client.*;
	import com.fasterxml.jackson.databind.JsonNode;
	import com.fasterxml.jackson.databind.ObjectMapper;

	import java.net.URI;
	import java.net.http.HttpClient;
	import java.net.http.HttpRequest;
	import java.net.http.HttpResponse;
	import java.nio.charset.StandardCharsets;

	public class Rechazo {

	    private static final String POST_URL =
	            "https://7e0d9ogwzd.execute-api.us-east-1.amazonaws.com/default/guardarTransacciones";

	    private static final String COLA_RECHAZO = "cola_rechazo";

	    private static final String[] BANCOS = {
	            "BANRURAL",
	            "BAC",
	            "BI",
	            "G&T"
	    };

	    public static void main(String[] args) throws Exception {

	        ConnectionFactory factory = new ConnectionFactory();
	        factory.setHost("localhost");

	        Connection connection = factory.newConnection();
	        Channel channel = connection.createChannel();

	        ObjectMapper mapper = new ObjectMapper();

	        // crear cola de rechazo
	        channel.queueDeclare(COLA_RECHAZO, true, false, false, null);

	        System.out.println("Sistema de validación de transacciones iniciado");

	        for (String banco : BANCOS) {

	            channel.queueDeclare(banco, true, false, false, null);

	            System.out.println("Atendiendo cola: " + banco);

	            DeliverCallback deliverCallback = (consumerTag, delivery) -> {

	                String message = new String(delivery.getBody(), StandardCharsets.UTF_8);

	                try {

	                    JsonNode nodo = mapper.readTree(message);

	                    String id = nodo.get("idTransaccion").asText();
	                    double monto = nodo.get("monto").asDouble();

	                    System.out.println("------------------------------------");
	                    System.out.println("Cola atendida: " + banco);
	                    System.out.println("Procesando ID: " + id);
	                    System.out.println("Monto: " + monto);

	                    if (monto > 4000) {

	                        // enviar a cola de rechazo
	                        channel.basicPublish(
	                                "",
	                                COLA_RECHAZO,
	                                null,
	                                message.getBytes()
	                        );

	                        System.out.println("Estado: RECHAZADA");
	                        System.out.println("Enviada a cola_rechazo");

	                    } else {

	                        // enviar al POST (flujo normal)
	                        HttpClient client = HttpClient.newHttpClient();

	                        HttpRequest request = HttpRequest.newBuilder()
	                                .uri(URI.create(POST_URL))
	                                .header("Content-Type", "application/json")
	                                .POST(HttpRequest.BodyPublishers.ofString(message))
	                                .build();

	                        HttpResponse<String> response =
	                                client.send(request, HttpResponse.BodyHandlers.ofString());

	                        System.out.println("Estado: ACEPTADA");
	                        System.out.println("Respuesta API: " + response.body());

	                    }

	                    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);

	                } catch (Exception e) {

	                    e.printStackTrace();

	                }

	            };

	            channel.basicConsume(banco, false, deliverCallback, consumerTag -> {});
	        }
	    }
	}


