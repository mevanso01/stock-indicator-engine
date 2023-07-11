declare module "collections/map" {
  class Map<TKey, TValue> {
    length: number;
    // eslint-disable-next-line @typescript-eslint/ban-ts-comment
    // @ts-ignore
    constructor(iterable?: NodeIterator);
    has(key: TKey): boolean;
    get(key: TKey, defaultKey?: TKey): TValue;
    set(key: TKey, value: TValue): void;
    add(value: TValue, key: TKey): void;
    delete(key: TKey): boolean;
    keys(): Array<TKey>;
    values(): Array<TValue>;
    entries(): Array<Array<any>>;
    addEach(valuesOrMap: any): Map<TKey, TValue>;
    deleteEach(valuesOrKeys, equals?: any): number;
    clear();
    // eslint-disable-next-line @typescript-eslint/ban-ts-comment
    // @ts-ignore
    iterate(): NodeIterator;
    // eslint-disable-next-line @typescript-eslint/ban-ts-comment
    // @ts-ignore
    iterator(): NodeIterator;
    forEach(callback: (value: TValue) => void, thisp?: Map<TKey, TValue>): void;
    map(
      callback: (value: TValue) => any,
      thisp?: Map<TKey, TValue>
    ): Array<any>;
    filter(
      callback: (value: TValue) => void,
      thisp?: Map<TKey, TValue>
    ): Array<TValue>;
    reduce(callback: (value: TValue) => any, basis: any): Array<any>;
    reduceRight(callback: (value: TValue) => any, basis: any): Array<any>;
    group(
      callback: (value: TValue) => any,
      thisp?: Map<TKey, TValue>,
      equals?: any
    ): Array<Array<any>>;
    some(
      callback: (value: TValue) => boolean,
      thisp?: Map<TKey, TValue>
    ): boolean;
    every(
      callback: (value: TValue) => boolean,
      thisp?: Map<TKey, TValue>
    ): boolean;
    only(): TValue;
    sorted(callback: (a: TValue, b: TValue) => number): Array<TValue>;
    reversed(): Map<TKey, TValue>;
    join(delimiter?: string): string;
  }

  export = Map;
}
