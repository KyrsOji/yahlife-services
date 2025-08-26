package com.yahlife.readsync;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;

import java.io.FileInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;

public class ReadSyncApp {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  public static void main(String[] args) throws Exception {
    String bootstrap = firstNonNull(System.getProperty("kafka.bootstrap.servers"),
        System.getenv("KAFKA_BOOTSTRAP"), argValue(args, "--bootstrap"),
        "kafka.yahlife.com:9094");
    String clientCfgPath = firstNonNull(System.getProperty("kafka.client.config"),
        System.getenv("KAFKA_CLIENT_CONFIG"), argValue(args, "--client-config"));
    String appId   = firstNonNull(System.getProperty("streams.app.id"),
        System.getenv("KAFKA_STREAMS_APP_ID"), argValue(args, "--app-id"),
        "readsync-g1");
    String stateDir= firstNonNull(System.getProperty("streams.state.dir"),
        System.getenv("KAFKA_STREAMS_STATE_DIR"), argValue(args, "--state-dir"),
        "/tmp/readsync");
    String readCmd = firstNonNull(System.getProperty("topic.read.cmd"),
        System.getenv("TOPIC_READ_CMD"), argValue(args, "--read-cmd"),
        "notify.read.cmd");
    String readEvt = firstNonNull(System.getProperty("topic.read.evt"),
        System.getenv("TOPIC_READ_EVT"), argValue(args, "--read-evt"),
        "notify.read.evt");
    String stateTopic = firstNonNull(System.getProperty("topic.read.state"),
        System.getenv("TOPIC_READ_STATE"), argValue(args, "--state-topic"),
        "notify.read.state");

    Properties props = new Properties();
    props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
    props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);
    props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
    props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
    props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

    if (clientCfgPath != null && Files.exists(Path.of(clientCfgPath))) {
      try (FileInputStream fis = new FileInputStream(clientCfgPath)) {
        Properties client = new Properties(); client.load(fis); props.putAll(client);
      }
    }

    StreamsBuilder b = new StreamsBuilder();
    KStream<String,String> in = b.stream(readCmd, Consumed.with(Serdes.String(), Serdes.String()));

    // Key by messageId#globalUserId
    KStream<String,String> keyed = in.selectKey((k,v) -> keyFrom(v));

    // Write latest state to compacted topic and emit an event
    keyed.mapValues(ReadSyncApp::statePayload)
         .to(stateTopic, Produced.with(Serdes.String(), Serdes.String()));

    keyed.mapValues(ReadSyncApp::eventPayload)
         .to(readEvt, Produced.with(Serdes.String(), Serdes.String()));

    Topology topo = b.build();
    KafkaStreams streams = new KafkaStreams(topo, props);
    Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    CountDownLatch latch = new CountDownLatch(1);
    streams.setStateListener((ns, os) -> { if (ns == KafkaStreams.State.ERROR) latch.countDown(); });
    streams.start();
    latch.await();
  }

  private static String keyFrom(String json) {
    try {
      JsonNode root = MAPPER.readTree(json);
      String mid = root.path("messageId").asText("");
      String uid = root.path("user").path("globalUserId").asText("");
      return (mid.isBlank() || uid.isBlank())
          ? UUID.randomUUID().toString()
          : mid + "#" + uid;
    } catch (Exception e) {
      return UUID.randomUUID().toString();
    }
  }

  private static String statePayload(String json) {
    try {
      JsonNode root = MAPPER.readTree(json);
      String action = root.path("action").asText("READ"); // READ/UNREAD
      long ts = Instant.now().toEpochMilli();
      return "{\"state\":\"" + action.toUpperCase() + "\",\"ts\":" + ts + "}";
    } catch (Exception e) {
      return "{\"state\":\"READ\"}";
    }
  }

  private static String eventPayload(String json) {
    try {
      JsonNode root = MAPPER.readTree(json);
      String mid = root.path("messageId").asText("");
      String uid = root.path("user").path("globalUserId").asText("");
      String action = root.path("action").asText("READ");
      long ts = Instant.now().toEpochMilli();
      return String.format(
          "{\"messageId\":\"%s\",\"globalUserId\":\"%s\",\"action\":\"%s\",\"ts\":%d}",
          mid, uid, action.toUpperCase(), ts);
    } catch (Exception e) {
      return "{}";
    }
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
