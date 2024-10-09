import KafkaClient from '../../services/KafkaClient';

import config = require('../../config/Config');

const topicName = config.get('kafkaPolygonTopic');
const topicNumPartitions = config.get('kafkaPolygonTopicNumPartitions');
const topicReplicationFactor = config.get('kafkaPolygonTopicReplicaFactor');
const topicCreationRetryInterval = 5000;


class KafkaStreamer implements EventStreamer {
  private kafkaClient: KafkaClient;
  private topicReady: boolean;

  constructor () {
    this.kafkaClient = new KafkaClient();
    this.kafkaClient.initProducer();
  }

  async prepareChannels (numChannels: number) {
    this.topicReady = await this.kafkaClient.createTopic(topicName, topicNumPartitions, topicReplicationFactor);
    if (this.topicReady) {
      console.log(`***Kafka Topic ${topicName} is ready!`);
    } else {
      setTimeout(() => {
        this.prepareChannels(numChannels);
      }, topicCreationRetryInterval);
    }
  }

  async emit (channelId: number, data: any, key: string) {
    if (!this.topicReady || !this.kafkaClient.connected) {
      return;
    }
    await this.kafkaClient.sendMessage(topicName, key, JSON.stringify(data));
  }
}

export default KafkaStreamer;
