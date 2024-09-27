import KafkaClient from '../../services/KafkaClient';

class KafkaStreamer implements EventStreamer {
  private kafkaClient: KafkaClient;

  constructor () {
    this.kafkaClient = new KafkaClient();
  }

  prepareChannels: (numChannels: number) => {

  }

  emit: (channelId: number, data: any) => {

  }
}

export default KafkaStreamer;
