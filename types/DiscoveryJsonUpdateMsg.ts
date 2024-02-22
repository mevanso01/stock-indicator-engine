export interface DiscoveryJsonUpdateCommand {
  data: Array<any>;
  dailyS3?: boolean;
  dailyCdn?: boolean;
  dailyCdnInvalidation?: boolean;
  monthlyS3?: boolean;
  monthlyS3Key?: string;
}