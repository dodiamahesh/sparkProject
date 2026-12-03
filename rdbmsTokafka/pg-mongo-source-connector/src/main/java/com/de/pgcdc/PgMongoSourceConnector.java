package com.de.pgcdc;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka Connect source connector: PostgreSQL / EDB EPAS tables -> ONE Kafka topic, in the same JSON format
 * as the MongoDB source connector (change events with operationType, ns, documentKey, fullDocument ...).
 *
 * One replication slot can be read by only one connection, so there is always exactly one task.
 */
public class PgMongoSourceConnector extends SourceConnector {

    public static final String VERSION = "1.0.0";

    private Map<String, String> props;

    @Override
    public void start(Map<String, String> props) {
        new PgMongoConnectorConfig(props); // fails fast on a bad config
        this.props = new HashMap<>(props);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return PgMongoSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return List.of(props);
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return PgMongoConnectorConfig.CONFIG_DEF;
    }

    @Override
    public String version() {
        return VERSION;
    }
}
