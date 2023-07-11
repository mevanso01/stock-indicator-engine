declare module "stocktwits" {
  export interface Result {
    body?: any;
    limit?: number;
    remaining?: number;
    reset?: Date;
  }

  export function get(
    method: string,
    callback: (error?: any, result?: Result) => void
  ): void;
  export function get(
    method: string,
    options: any,
    callback: (error?: any, result?: Result) => void
  ): void;
}
