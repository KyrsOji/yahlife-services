package com.yahlife.aio;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.FileInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;
import java.util.UUID;

public class AIOrchestrator {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  public static void main(String[] args) throws Exception {
    String bootstrap = firstNonNull(System.getProperty("kafka.bootstrap.servers"),
        System.getenv("KAFKA_BOOTSTRAP"), argValue(args, "--bootstrap"),
        "kafka.yahlife.com:9094");
    String clientCfgPath = firstNonNull(System.getProperty("kafka.client.config"),
        System.getenv("KAFKA_CLIENT_CONFIG"), argValue(args, "--client-config"));
    String reqTopic = firstNonNull(System.getProperty("topic.req"),
        System.getenv("TOPIC_REQ"), argValue(args, "--req"),
        "ai.request.in");
    String resTopic = firstNonNull(System.getProperty("topic.res"),
        System.getenv("TOPIC_RES"), argValue(args, "--res"),
        "ai.response.out");
    String apiKey = firstNonNull(System.getenv("OPENAI_API_KEY"),
        argValue(args, "--openai-key"));
    String groupId = System.getProperty("group.id",
        System.getenv().getOrDefault("GROUP_ID", "ai-orchestrator-g1"));

    if (apiKey == null || apiKey.isBlank()) {
      System.err.println("OPENAI_API_KEY is not set. Pass --openai-key or set env var.");
      System.exit(1);
    }

    Properties consumerProps = new Properties();
    consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
    consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    if (clientCfgPath != null && Files.exists(Path.of(clientCfgPath))) {
      try (FileInputStream fis = new FileInputStream(clientCfgPath)) {
        Properties client = new Properties(); client.load(fis); consumerProps.putAll(client);
      }
    }

    Properties producerProps = new Properties();
    producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
    producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    if (clientCfgPath != null && Files.exists(Path.of(clientCfgPath))) {
      try (FileInputStream fis = new FileInputStream(clientCfgPath)) {
        Properties client = new Properties(); client.load(fis); producerProps.putAll(client);
      }
    }

    try (KafkaConsumer<String,String> consumer = new KafkaConsumer<>(consumerProps);
         KafkaProducer<String,String> producer = new KafkaProducer<>(producerProps)) {
      consumer.subscribe(java.util.List.of(reqTopic));
      HttpClient http = HttpClient.newHttpClient();

      while (true) {
        ConsumerRecords<String,String> records = consumer.poll(Duration.ofSeconds(1));
        records.forEach(rec -> {
          String key = (rec.key() != null) ? rec.key() : UUID.randomUUID().toString();
          try {
            String out = callOpenAI(apiKey, rec.value(), http);
            producer.send(new ProducerRecord<>(resTopic, key, out));
          } catch (Exception e) {
            e.printStackTrace();
          }
        });
        consumer.commitAsync();
      }
    }
  }

  private static String callOpenAI(String apiKey, String requestJson, HttpClient http) throws Exception {
    JsonNode root = MAPPER.readTree(requestJson);
    String model = root.path("model").asText("gpt-4o-mini");
    JsonNode input = root.path("input").path("messages");

    ArrayNode messages;
    if (input.isArray() && input.size() > 0) {
      messages = (ArrayNode) input;
    } else {
      messages = MAPPER.createArrayNode();
      ObjectNode m = MAPPER.createObjectNode();
      m.put("role", "user");
      m.put("content", root.path("prompt").asText("Hello!"));
      messages.add(m);
    }

    ObjectNode body = MAPPER.createObjectNode();
    body.put("model", model);
    body.set("messages", messages);

    HttpRequest req = HttpRequest.newBuilder(URI.create("https://api.openai.com/v1/chat/completions"))
        .header("Authorization", "Bearer " + apiKey)
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body.toString(), StandardCharsets.UTF_8))
        .build();

    HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
    if (resp.statusCode() / 100 != 2) {
      ObjectNode err = MAPPER.createObjectNode();
      err.put("error", "openai_failed");
      err.put("status", resp.statusCode());
      err.put("body", resp.body());
      return err.toString();
    }

    JsonNode jr = MAPPER.readTree(resp.body());
    String content = jr.path("choices").path(0).path("message").path("content").asText("");

    ObjectNode out = MAPPER.createObjectNode();
    out.put("requestId", root.path("requestId").asText(UUID.randomUUID().toString()));
    out.put("client", root.path("client").asText("unknown"));
    out.put("content", content);
    return out.toString();
  }

  private static String firstNonNull(String... vals){
    for (String v: vals) if (v != null && !v.isBlank()) return v;
    return null;
  }
  private static String argValue(String[] args, String key){
    for (int i = 0; i < args.length - 1; i++)
      if (key.equals(args[i])) return args[i + 1];
    return null;
  }
}
