import { Kafka, Producer } from 'kafkajs';

import config = require('../config/Config');

const connectRetryInterval = 5000;


class KafkaClient {
  private kafka: Kafka;
  private producer: Producer;

  public connected: boolean;

  constructor() {
    const brokersStr: string = config.get('kafkaBrokers');
    const brokers = brokersStr.split(',');
    this.kafka = new Kafka({
      clientId: 'discovery-master',
      brokers
    });

    this.initProducer();
  }

  async initProducer() {
    try {
      this.producer = this.kafka.producer();

      await this.producer.connect();

      this.connected = true;
      console.log('***Kafka Producer is ready!');
    } catch (e) {
      console.log(this.constructor.name, 'initProducer Error:', e);
      setTimeout(() => {
        this.initProducer();
      }, connectRetryInterval);
    }
  }

  async createTopic(topic: string, numPartitions: number = 1, replicationFactor: number = 1) {
    const admin = this.kafka.admin();
    try {
      await admin.connect();

      const topics = await admin.listTopics();

      if (topics.includes(topic)) {
        return true;
      }

      await admin.createTopics({
        topics: [{
          topic,
          numPartitions,
          replicationFactor
        }]
      })

      return true;
    } catch (e) {
      console.log(this.constructor.name, 'createTopic Error:', e);
      return false;
    }
  }

  async sendMessage(topic: string, key: string, message: string) {
    if (!this.connected) {
      return;
    }
    try {
      // TODO: do we need batching here?
      await this.producer.send({
        topic,
        messages: [
          { key: key, value: message }
        ],
      })
    } catch (e) {
      console.log(this.constructor.name, 'sendMessage Error:', e);
    }
  }
}

export default KafkaClient;
