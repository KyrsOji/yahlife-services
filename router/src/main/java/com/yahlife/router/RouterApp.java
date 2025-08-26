// full RouterApp code
package com.yahlife.router;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.KStream;

import java.io.FileInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CountDownLatch;

public class RouterApp {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  public static void main(String[] args) throws Exception {
    String bootstrap = firstNonNull(System.getProperty("kafka.bootstrap.servers"),
        System.getenv("KAFKA_BOOTSTRAP"), argValue(args, "--bootstrap"),
        "kafka.yahlife.com:9094");

    String clientCfgPath = firstNonNull(System.getProperty("kafka.client.config"),
        System.getenv("KAFKA_CLIENT_CONFIG"), argValue(args, "--client-config"));

    String appId = firstNonNull(System.getProperty("streams.app.id"),
        System.getenv("KAFKA_STREAMS_APP_ID"), argValue(args, "--app-id"),
        "router-g1");

    String stateDir = firstNonNull(System.getProperty("streams.state.dir"),
        System.getenv("KAFKA_STREAMS_STATE_DIR"), argValue(args, "--state-dir"),
        "/tmp/router");

    String inTopic = firstNonNull(System.getProperty("topic.canon.cmd"),
        System.getenv("TOPIC_CANON_CMD"), argValue(args, "--in"),
        "notify.message.cmd");

    String toMatrix = firstNonNull(System.getProperty("topic.to.matrix"),
        System.getenv("TOPIC_TO_MATRIX"), argValue(args, "--out-matrix"),
        "notify.matrix.cmd");

    String toLiferay = firstNonNull(System.getProperty("topic.to.liferay"),
        System.getenv("TOPIC_TO_LIFERAY"), argValue(args, "--out-liferay"),
        "notify.liferay.cmd");

    String toExo = firstNonNull(System.getProperty("topic.to.exo"),
        System.getenv("TOPIC_TO_EXO"), argValue(args, "--out-exo"),
        "notify.exo.cmd");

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
    KStream<String,String> input = b.stream(inTopic, Consumed.with(Serdes.String(), Serdes.String()));

    KStream<String,String> normalized = input.selectKey((k,v) -> extractMessageKey(v));

    normalized.filter((k,v) -> target("matrix", v)).to(toMatrix, Produced.with(Serdes.String(), Serdes.String()));
    normalized.filter((k,v) -> target("liferay", v)).to(toLiferay, Produced.with(Serdes.String(), Serdes.String()));
    normalized.filter((k,v) -> target("exo", v)).to(toExo, Produced.with(Serdes.String(), Serdes.String()));

    Topology topo = b.build();
    final KafkaStreams streams = new KafkaStreams(topo, props);

    Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

    CountDownLatch latch = new CountDownLatch(1);
    streams.setStateListener((newState, oldState) -> {
      if (newState == KafkaStreams.State.ERROR) latch.countDown();
    });

    streams.start();
    latch.await();
  }

  private static boolean target(String app, String json) {
    try {
      JsonNode root = MAPPER.readTree(json);
      JsonNode arr = root.get("toApps");
      if (arr == null || !arr.isArray() || arr.size() == 0) return true;
      for (JsonNode n : arr) if (app.equalsIgnoreCase(n.asText())) return true;
      return false;
    } catch (Exception e) {
      return true;
    }
  }

  private static String extractMessageKey(String json) {
    try {
      JsonNode root = MAPPER.readTree(json);
      if (root.hasNonNull("messageId")) return root.get("messageId").asText();
      if (root.hasNonNull("threadId")) return root.get("threadId").asText();
    } catch (Exception ignored) {}
    return UUID.randomUUID().toString();
  }

  private static String firstNonNull(String... vals){ for (String v:vals) if (v!=null && !v.isBlank()) return v; return null; }
  private static String argValue(String[] args, String key){ for(int i=0;i<args.length-1;i++) if(key.equals(args[i])) return args[i+1]; return null; }
}
