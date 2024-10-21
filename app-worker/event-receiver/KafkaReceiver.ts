import { EventEmitter } from "stream";
import { EventListener } from ".";
import SymbolAllocator from "../../services/SymbolAllocator";
import KafkaClient from '../../services/KafkaClient';

import config = require('../../config/Config');

import { TOKENS as DI_TOKENS, container as DI_container } from '../../di';

const topicName = config.get('kafkaPolygonTopic');
const workerId = config.get('workerId');
const consumeRetryInterval = 5000;


class KafkaListener extends EventEmitter implements EventListener {
  private kafkaClient: KafkaClient;
  private symbolAllocator: SymbolAllocator;

  constructor() {
    super();
    this.kafkaClient = new KafkaClient();
    this.symbolAllocator = DI_container.get(DI_TOKENS.symbolAllocator);
  }

  async listen() {
    await this.kafkaClient.initConsumer(`polygon-consumer-${config.get('env')}-${workerId}`);
    await this.startConsuming();
  }

  async startConsuming() {
    if (this.kafkaClient.connected) {
      console.log(`***Started listening topic: ${topicName}`);
      this.kafkaClient.consumeTopic(topicName, message => {
        const symbol = message.key.toString();
        if (this.symbolAllocator.isMySymbol(symbol)) {
          this.emit('polygon', message.value.toString());
        }
      });
    } else {
      setTimeout(() => {
        this.startConsuming();
      }, consumeRetryInterval);
    }
  }
}

export default KafkaListener;
