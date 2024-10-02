import path = require('path');
import { ChildProcess, fork } from 'child_process';

import { DiscoveryRedisUpdateMsg } from '../types/DiscoveryRedisUpdateMsg';


class DiscoveryRedisUpdater {
  private discoveryRedisUpdateProcess: ChildProcess;

  constructor() {
  }

  init() {
    const forkProcess = () => {
      this.discoveryRedisUpdateProcess = fork(path.resolve(__dirname, 'DiscoveryRedisUpdaterHandler.js'));
  
      this.discoveryRedisUpdateProcess.on('exit', () => {
        this.discoveryRedisUpdateProcess = null;
        forkProcess();
      });
    }

    forkProcess();
  }

  storeData (symbol: string, field: string, data: any) {
    if (this.discoveryRedisUpdateProcess) {
      if (symbol && field) {
        const message: DiscoveryRedisUpdateMsg = {
          symbol,
          field,
          data
        };
        this.discoveryRedisUpdateProcess.send(message);
      }
    }
  }
}

export default DiscoveryRedisUpdater;
