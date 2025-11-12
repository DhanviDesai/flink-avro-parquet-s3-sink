package org.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.apicurio.registry.serde.avro.AvroKafkaDeserializer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import org.apache.avro.generic.GenericRecord;
import org.apache.commons.codec.StringDecoder;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.serialization.TypeInformationSerializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchemaBuilder;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.formats.avro.AvroDeserializationSchema;
import org.apache.flink.formats.avro.AvroRowDataDeserializationSchema;
import org.apache.flink.formats.avro.RegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentSchemaRegistryCoder;
import org.apache.flink.formats.avro.registry.confluent.debezium.DebeziumAvroDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.streaming.connectors.kafka.table.KafkaConnectorOptions;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.parquet.hadoop.ParquetWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.sql.Time;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.formats.parquet.avro.ParquetAvroWriters;
import org.apache.flink.formats.parquet.ParquetWriterFactory;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public class Main {
    private static final Logger LOG = LoggerFactory.getLogger(Main.class);

    public static class ApicurioAvroDeserializationSchema implements KafkaRecordDeserializationSchema<GenericRecord> {

        private final String schemaRegistryUrl;
        private transient AvroKafkaDeserializer<GenericRecord> deserializer;
        
        public ApicurioAvroDeserializationSchema(String schemaRegistryUrl) {
            this.schemaRegistryUrl = schemaRegistryUrl;
        }
        
        @Override
        public void open(DeserializationSchema.InitializationContext context) throws Exception {
            Map<String, Object> config = new HashMap<>();
            config.put("apicurio.registry.url", schemaRegistryUrl);
            
            deserializer = new AvroKafkaDeserializer<>();
            deserializer.configure(config, false);
        }
        
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<GenericRecord> out) throws IOException {
            // Call Apicurio's deserialize with topic name and value
            GenericRecord avroRecord = deserializer.deserialize(record.topic(), record.headers(), record.value());
            out.collect(avroRecord);
        }
        
        @Override
        public TypeInformation<GenericRecord> getProducedType() {
            return TypeInformation.of(GenericRecord.class);
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("Hello world!");

        Configuration conf = new Configuration();
        conf.setString("s3.endpoint", "http://localhost:9000");
        conf.setString("s3.access-key", "minioadmin");
        conf.setString("s3.secret-key", "minioadmin");
        conf.setString("s3.path-style-access", "true");
        conf.setString("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);

        final String apicurioRegistryUrl = "http://localhost:8090/";

        env.enableCheckpointing(TimeUnit.MINUTES.toMillis(1));


        // --- Define Kafka source ---
        KafkaSource<GenericRecord> source =
            KafkaSource.<GenericRecord>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics("cdc_group1_all_events_*")
            .setGroupId("flink-print")
            .setStartingOffsets(OffsetsInitializer.latest())
            .setDeserializer(
                new ApicurioAvroDeserializationSchema(apicurioRegistryUrl)
            )
            .build();

        // --- Define S3 Sink ---

        String s3BucketPath = "s3://cdc-data/";

        final ParquetWriterFactory<DebeziumPayload> parquetWriterFactory = ParquetAvroWriters.forReflectRecord(DebeziumPayload.class);

        final FileSink<DebeziumPayload> s3Sink = FileSink
            .forBulkFormat(new Path(s3BucketPath), parquetWriterFactory)
                .withBucketAssigner(new DbSchemaTableBucketAssignerParquet())
            .build();

        // --- Define datastream logic ---
        DataStream<GenericRecord> kafkaStream = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "Kafka Source"
        );

        DataStream<DebeziumPayload> parsedStream = kafkaStream.map(new ParseDebeziumJson())
                .name("Parse Debezium JSON");

        parsedStream.sinkTo(s3Sink).name("S3 Sink");

        LOG.info("Starting Flink job 'KafkaToS3Job'...");

        env.execute("Debezium kafka to S3 Partitioned Sink");

//        DataStreamSource<String> in = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source");
//
//        KafkaSink<String> sink = KafkaSink.<String>builder()
//            .setBootstrapServers("localhost:9092")
//            .setRecordSerializer(
//                    KafkaRecordSerializationSchema.builder()
//                            .setTopic("output_topic")
//                            .setValueSerializationSchema(new SimpleStringSchema())
//                            .build()
//            )
//            .build();
//
//        var transformed = in.map(value -> {
//            LOG.info("Received: " + value);
//            return value;
//        });
//
//        transformed.sinkTo(sink).name("kafka-out");
//
//        env.execute("kafka-print");




    }

    public static class DebeziumPayload implements Serializable {
        public DebeziumPayload() {}

        Map<String, Object> payload;
    }

    public static class ParsedMessage implements Serializable {
        private final String rawJson;
        private final String db;
        private final String schema;
        private final String table;

        public ParsedMessage(String rawJson, String db, String schema, String table) {
            this.rawJson = rawJson;
            this.db = db;
            this.schema = schema;
            this.table = table;
        }

        public String getRawJson() {
            return rawJson;
        }

        public String getDb() {
            return db;
        }

        public String getSchema() {
            return schema;
        }

        public String getTable() {
            return table;
        }
    }

    public static class ParseDebeziumJson implements MapFunction<String, DebeziumPayload> {
        private transient ObjectMapper objectMapper;

        @Override
        public DebeziumPayload map(String value) throws Exception {
            if(objectMapper == null) {
                objectMapper = new ObjectMapper();
            }
            try {
                JsonNode root = objectMapper.readTree(value);
                JsonNode payloadNode = root.path("payload");

                DebeziumPayload payload = new DebeziumPayload();
                payload.payload = objectMapper.convertValue(payloadNode, Map.class);

                return payload;
            } catch (Exception e) {
                LOG.warn("Failed to parse JSON: " + value, e);
                return new DebeziumPayload();
            }
        }
    }

    public static class ParseDebeziumJsonMap implements MapFunction<String, ParsedMessage> {
        private transient ObjectMapper objectMapper;

        @Override
        public ParsedMessage map(String value) throws Exception {
            if(objectMapper == null) {
                objectMapper = new ObjectMapper();
            }
            try {
                JsonNode root = objectMapper.readTree(value);
                JsonNode payload = root.path("payload");

                String db = payload.path("__db").asText("unknown_db");
                String schema = payload.path("__schema").asText("unknown_schema");
                String table = payload.path("__table").asText("unknown_table");

                return new ParsedMessage(value, db, schema, table);
            } catch (Exception e) {
                LOG.warn("Failed to parse JSON: " + value, e);
                return new ParsedMessage(value, "parse_error", "parse_error", "parse_error");
            }
        }
    }

    public static class DbSchemaTableBucketAssignerParquet implements BucketAssigner<DebeziumPayload, String> {
        @Override
        public String getBucketId(DebeziumPayload element, Context context) {
            // Implement logic to extract db, schema, table from DebeziumPayload
            String db = "unknown_db";
            String schema = "unknown_schema";
            String table = "unknown_table";

            if (element.payload != null) {
                Object dbObj = element.payload.get("__db");
                Object schemaObj = element.payload.get("__schema");
                Object tableObj = element.payload.get("__table");

                if (dbObj != null) {
                    db = dbObj.toString();
                }
                if (schemaObj != null) {
                    schema = schemaObj.toString();
                }
                if (tableObj != null) {
                    table = tableObj.toString();
                }
            }

            return String.format("%s/%s/%s", db, schema, table);
        }

        @Override
        public SimpleVersionedSerializer<String> getSerializer() {
            return new SimpleVersionedSerializer<String>() {
                @Override
                public int getVersion() {
                    return 0;
                }

                @Override
                public byte[] serialize(String s) throws IOException {
                    return new byte[0];
                }

                @Override
                public String deserialize(int i, byte[] bytes) throws IOException {
                    return "";
                }
            };
        }
    }

    public static class DbSchemaTableBucketAssigner implements BucketAssigner<ParsedMessage, String> {
        @Override
        public String getBucketId(ParsedMessage element, Context context) {
            return String.format("%s/%s/%s",
                    element.getDb(),
                    element.getSchema(),
                    element.getTable()
                    );
        }

        @Override
        public SimpleVersionedSerializer<String> getSerializer() {
            return new SimpleVersionedSerializer<String>() {
                @Override
                public int getVersion() {
                    return 0;
                }

                @Override
                public byte[] serialize(String s) throws IOException {
                    return new byte[0];
                }

                @Override
                public String deserialize(int i, byte[] bytes) throws IOException {
                    return "";
                }
            };
        }
    }
}
