import {
  S3,
  PutObjectCommand
} from '@aws-sdk/client-s3';
import {
  CloudFront,
  CreateInvalidationCommand
} from '@aws-sdk/client-cloudfront';
import moment = require('moment-timezone');

import { DiscoveryJsonUpdateCommand } from "../types/DiscoveryJsonUpdateMsg";
import { TFObject } from '../types/TFObject';

const s3          = new S3({ region: 'us-east-1' });
const cloudfront  = new CloudFront({ region: 'us-east-1' });

const DISCOVERY_FOLDER    = process.env.DISCOVERY_FOLDER;
const DISCOVERY_CDN_PATH  = process.env.DISCOVERY_CDN_PATH;
const CDN_DISTRIBUTION_ID = process.env.CDN_DISTRIBUTION_ID;


class DiscoveryJsonUpdater {
  constructor() {
    console.log('Child Process running for DiscoveryJsonUpdater');

    this.init();
  }

  init() {
    process.on('message', async (message: DiscoveryJsonUpdateCommand) => {
      const { data, ...flags } = message;
      const promises = [];
      if (flags.monthlyS3) {
        promises.push(this.updateMonthlyS3(data, flags.monthlyS3Key));
      } else {
        if (flags.dailyS3) {
          promises.push(this.updateS3(data));
        }
        if (flags.dailyCdn) {
          promises.push(this.updateCDN(data, flags.dailyCdnInvalidation));
        }
      }
      await Promise.all(promises);
    });
  }

  async updateS3(data: Array<any>) {
    const folder = DISCOVERY_FOLDER || 'discovery';

    try {
      console.log('DISCOVERY S3 UPDATE:', 'started', new Date());

      const s3obj_key = `${folder}/discovery-${moment().tz('America/New_York').format("YYYY-MM-DD")}.json`;

      const putCommand = new PutObjectCommand({
        Bucket: "52highandlows",
        Key: s3obj_key,
        Body: JSON.stringify(data),
        ContentType: "application/json"
      })
      await s3.send(putCommand);
      console.log('DISCOVERY S3 UPDATE:', 'done', new Date());
    } catch (err) {
      console.log('DISCOVERY S3 UPDATE:', err)
    }
  }

  async updateCDN(data: Array<any>, cdnInvalidation: boolean) {
    const cdn_path = DISCOVERY_CDN_PATH;
    const cdn_distribution_id = CDN_DISTRIBUTION_ID;

    if (cdn_path && cdn_distribution_id) {
      const timeframes = ['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo'];

      const parsedData: TFObject<Array<any>> = this.splitDiscoveryDataPerTimeframe(data);

      console.log('DISCOVERY CDN UPDATE:', 'started', new Date());
      await Promise.all(timeframes.map(async (tf) => {
        try {
          // console.log('DISCOVERY CDN UPDATE:', tf, 'started', new Date());

          const cdn_s3obj_key = `${cdn_path}/discovery-${tf}.json`;
          const putCommand = new PutObjectCommand({
            Bucket: "momo-cdn-data",
            Key: cdn_s3obj_key,
            Body: JSON.stringify(parsedData[tf]),
            ContentType: "application/json"
          })

          await s3.send(putCommand);
          // console.log('DISCOVERY CDN UPDATE:', tf, 'done', new Date());
        } catch (e) {
          console.log('Error CDN Discovery S3 update', tf, e);
        }
      })).then(async () => {
        console.log('DISCOVERY CDN UPDATE:', 'done', new Date());

        if (cdnInvalidation) {
          const params = {
            DistributionId: cdn_distribution_id, /* required */
            InvalidationBatch: { /* required */
              CallerReference: `${(new Date()).getTime()}`, /* required */
              Paths: { /* required */
                Quantity: 1, /* required */
                Items: [
                  `/${cdn_path}/*`,
                  /* more items */
                ]
              }
            }
          };
          try {
            const invalidationCommand = new CreateInvalidationCommand(params);
            await cloudfront.send(invalidationCommand);
            console.log('DISCOVERY CDN UPDATE:', 'CDN invalidated', new Date());
          } catch (err1) {
            console.log('Error CDN Invalidation', err1);
          }
        }
      })
    }
  }

  async updateMonthlyS3(data, s3Key: string) {
    try {
      const putCommand = new PutObjectCommand({
        Bucket: "52highandlows",
        Key: s3Key,
        Body: JSON.stringify(data),
        ContentType: "application/json"
      })
      await s3.send(putCommand)
    } catch (err) {
      console.log('Error Monthly S3 update', err);
    }
  }

  splitDiscoveryDataPerTimeframe(data: Array<any>): TFObject<Array<any>> {
    const result: TFObject<Array<any>> = {
      '1m': [],
      '3m': [],
      '5m': [],
      '15m': [],
      '30m': [],
      '1h': [],
      '2h': [],
      '4h': [],
      '1d': [],
      '1w': [],
      '1mo': []
    }

    const timeframes = ['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo'];
    for (const security of data) {
      for (const tf of timeframes) {
        try {
          const cloned = {
            ...security
          };

          // Handle array properties
          const arrayTypeFields = ['p', 'vws', 'z', 'tr', 'st', 'mf', 'rv', 'tc'];
          const arrayToTimeframe = {
            '1m': 8,
            '3m': 10,
            '5m': 9,
            '15m': 0,
            '30m': 1,
            '1h': 2,
            '2h': 3,
            '4h': 4,
            '1d': 5,
            '1w': 6,
            '1mo': 7
          }
          for (const field of arrayTypeFields) {
            cloned[field] = cloned[field]?.[arrayToTimeframe[tf]];
          }

          // Handle Momentum
          {
            const tfFieldMap = {
              '1m': 'm1',
              '3m': 'm3',
              '5m': 'm5',
              '15m': 'm15',
              '30m': 'm30',
              '1h': 'm60',
              '2h': 'm120',
              '4h': 'm240',
              '1d': 'm',
              '1w': 'm1w',
              '1mo': 'm1m'
            }
            cloned['m'] = cloned[tfFieldMap[tf]];
            for (const momentumTf in tfFieldMap) {
              const field = tfFieldMap[momentumTf];
              if (field !== 'm') {
                delete cloned[field];
              }
            }
          }

          // Handle VWap
          {
            const tfFieldMap = {
              '1m': 'vw1m',
              '3m': 'vw3m',
              '5m': 'vw5m',
              '15m': 'vw15m',
              '30m': 'vw30m',
              '1h': 'vw1h',
              '2h': 'vw2h',
              '4h': 'vw4h',
              '1d': 'vw',
              '1w': 'vw1W',
              '1mo': 'vw1M'
            }
            cloned['vw'] = cloned[tfFieldMap[tf]];
            for (const vwapTf in tfFieldMap) {
              const field = tfFieldMap[vwapTf];
              if (field !== 'vw') {
                delete cloned[field];
              }
            }
          }

          result[tf].push(cloned);
        } catch (err) {
          console.log('Error splitDiscoveryDataPerTimeframe', security.s, err);
        }
      }
    }

    return result;
  }
}

new DiscoveryJsonUpdater();
