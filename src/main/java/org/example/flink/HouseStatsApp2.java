package org.example.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.lit;
import org.apache.flink.table.api.Tumble;

public class HouseStatsApp2 {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tableEnv =
                StreamTableEnvironment.create(env);

        // === CEL 3: Konfiguracja checkpointów – uzupełnić w trakcie warsztatu ===
        // env.enableCheckpointing(...);
        // env.getCheckpointConfig().setCheckpointingMode(...);
        // env.getCheckpointConfig().setCheckpointStorage(...);

        // === Źródło ===
        tableEnv.executeSql("""
                CREATE TABLE house_events (
                    house      STRING,
                    `character` STRING,
                    score      INT,
                    ts         TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
                    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
                ) WITH (
                    'connector'                     = 'kafka',
                    'topic'                         = 'kafka-input',
                    'properties.bootstrap.servers'  = 'kafka-1:9092,kafka-2:9093',
                    'properties.group.id'           = 'flink-house-stats',
                    'scan.startup.mode'             = 'earliest-offset',
                    'format'                        = 'json'
                )
                """);

        // === Agregacja okienkowa – Tumbling 15 s ===
        Table result = tableEnv
                .from("house_events")
                .window(Tumble.over(lit(15).seconds()).on($("ts")).as("w"))
                .groupBy($("house"), $("w"))
                .select(
                        $("house"),
                        $("house").count().as("how_many"),
                        $("score").sum().as("sum_score"),
                        $("w").start().as("window_start"),
                        $("w").end().as("window_end")
                );

        // === CEL 1: Ujście MySQL – uzupełnić w trakcie warsztatu ===

        // === CEL 2: DataStream API – uzupełnić w trakcie warsztatu ===
    }
}