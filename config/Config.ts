import * as convict from "convict";
import * as convict_format_with_validator from 'convict-format-with-validator';

// Add all formats
convict.addFormats(convict_format_with_validator);

const config = convict({
  env: {
    doc: "The applicaton environment.",
    format: ["production", "development", "test"],
    default: "development",
    env: "NODE_ENV"
  },
  ip: {
    doc: "The IP address to bind to.",
    format: "ipaddress",
    default: "127.0.0.1",
    env: "IP_ADDRESS"
  },
  port: {
    doc: "The port to bind to.",
    format: "port",
    default: 3001,
    env: "PORT"
  },
  activetickServerHost: {
    doc: "The ActiveTick server's host.",
    format: "url",
    default: "momo-activetick.us-east-1.elasticbeanstalk.com",
    ENV: "ACTIVETICK_HOST"
  },
  activetickServerPort: {
    doc: "The ActiveTick server's port.",
    format: "port",
    default: 80,
    ENV: "ACTIVETICK_PORT"
  },
  databaseHost: {
    doc: "The database server's IP address.",
    format: "url",
    default: "127.0.0.1",
    env: "RDS_HOSTNAME"
  },
  databasePort: {
    doc: "The database server's port.",
    format: "port",
    default: 3306,
    env: "RDS_PORT"
  },
  databaseUsername: {
    doc: "The database server's username.",
    format: "*",
    default: "root",
    env: "RDS_USERNAME"
  },
  databasePassword: {
    doc: "The database server's password.",
    format: "*",
    default: "",
    env: "RDS_PASSWORD"
  },
  awsRegion: {
    doc: "The AWS region to be used when managing the ActiveTick server.",
    format: "*",
    default: "us-east-1",
    env: "AWS_REGION"
  },
  awsAccessKeyId: {
    doc: "AWS Access Key ID to be used for managing the ActiveTick server.",
    format: "*",
    default: "",
    env: "AWS_ACCESS_KEY_ID"
  },
  awsSecretAccessKey: {
    doc: "AWS Secret Access Key to be used for managing the ActiveTick server.",
    format: "*",
    default: "",
    env: "AWS_SECRET_ACCESS_KEY"
  },
  activeTickEnvironmentName: {
    doc: "ElasticBeanstalk Environment Name of the ActiveTick instance.",
    format: "*",
    default: "momoActivetick-env",
    env: "ACTIVETICK_ENVIRONMENT_NAME"
  },
  activeTickInstanceId: {
    doc: "AWS EC2 Instance ID of the ActiveTick instance.",
    format: "*",
    default: "i-df1d2833",
    env: "ACTIVETICK_INSTANCE_ID"
  },
  datasourceEnvironmentName: {
    doc: "ElasticBeanstalk Environment Name of the datasource instance.",
    format: "*",
    default: "momoActivetick-env",
    env: "DATASOURCE_ENVIRONMENT_NAME"
  },
  tradeMeterPeriod: {
    doc: "How large (in milleseconds) the trade meter window is.",
    format: "*",
    default: 1000 * 60 * 2,
    env: "TRADE_METER_PERIOD"
  },
  tradeMeterFrequency: {
    doc: "How long (in milleseconds) between trade meter updates.",
    format: "*",
    default: 1000,
    env: "TRADE_METER_FREQUENCY"
  },
  trendingStatusUpdaterPeriod: {
    doc:
      "How long (in milleseconds) the TrendingStatusUpdater waits between checks",
    format: "nat",
    default: 1000 * 60 * 5,
    env: "TRENDING_STATUS_UPDATER_PERIOD"
  },
  trendingStatusCacheTime: {
    doc: "How long (in milleseconds) trending statuses are considered relevant",
    format: "nat",
    default: 1000 * 60 * 60 * 5,
    env: "TRENDING_STATUS_CACHE_TIME"
  },
  newsRecencyThreshold: {
    doc: "Maximum recency time threshold should each symbol keep updated with news",
    format: "nat",
    default: 5 * 24 * 60 * 60 * 1000,   // 5 days
    env: "NEWS_RECENCY_THRESHOLD"
  },
  uvFetchFrequency: {
    doc: "UVOl fetcher frequency",
    format: "nat",
    default: 15 * 60 * 1000,
    env: "UV_FETCH_FREQUENCY"
  },
  splitFetchFrequency: {
    doc: "Stock Split fetcher frequency",
    format: "nat",
    default: 60 * 60 * 1000,
    env: "SPLIT_FETCH_FREQUENCY"
  },
  realtimeEmitFrequency: {
    doc: "Discovery data realtime update emit frequency",
    format: Number,
    default: 1 * 1000,
    env: "REALTIME_EMIT_FREQUENCY"
  },
  cdnInvalidation: {
    doc: "Enabled/disable Discovery CDN Invalidation",
    format: Boolean,
    default: false,
    env: "DISCOVERY_CDN_INVALIDATION"
  },
  cdnInvalidationInterval: {
    doc: "Time interval in minutes for CDN invalidation",
    format: Number,
    default: 5,
    env: "DISCOVERY_CDN_DELAY"
  },
  redisHost: {
    doc: "Redis server host url.",
    format: "url",
    default: "127.0.0.1",
    env: "REDIS_HOST"
  },
  redisPort: {
    doc: "The Redis server's port.",
    format: "port",
    default: 6379,
    env: "REDIS_PORT"
  },
  discoveryRedisHost: {
    doc: "Discovery Redis server host url.",
    format: "url",
    default: "127.0.0.1",
    env: "DISCOVERY_REDIS_HOST"
  },
  discoveryRedisPort: {
    doc: "Discovery Redis server port.",
    format: "port",
    default: 6379,
    env: "DISCOVERY_REDIS_PORT"
  },
  numWorkers: {
    doc: "Number of worker processors.",
    format: Number,
    default: 2,
    env: "NUM_WORKERS"
  },
  kafkaBrokers: {
    doc: "List of Kafka brokers with comma separated.",
    format: String,
    default: "localhost:9092",
    env: "KAFKA_BROKERS"
  },
  kafkaPolygonTopic: {
    doc: "Topic name for polygon events.",
    format: String,
    default: "polygon-events",
    env: "KAFKA_POLYGON_TOPIC"
  },
  kafkaPolygonTopicNumPartitions: {
    doc: "Number of partitions for Polygon topic.",
    format: Number,
    default: 6,
    env: "KAFKA_POLYGON_TOPIC_NUM_PARTITIONS"
  },
  kafkaPolygonTopicReplicaFactor: {
    doc: "ReplicationFactor for Polygon topic.",
    format: Number,
    default: 1,
    env: "KAFKA_POLYGON_TOPIC_REPLICA_FACTOR"
  },
  instanceType: {
    doc: "Instance type: master/worker",
    format: String,
    default: "master",
    env: "INSTANCE_TYPE"
  },
  workerId: {
    doc: "Worker instance id",
    format: Number,
    default: 0,
    env: "WORKER_ID"
  }
});

config.loadFile("./config/defaults/symbols.json");

// load environment dependent configuration
const env = config.get("env");
config.loadFile("./config/environments/" + env + ".json");

// perform validation
config.validate();

export = config;
