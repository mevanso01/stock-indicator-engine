import Pubnub = require("pubnub");

export default class PubnubClient {
  pubnub: Pubnub;

  constructor() {
    this.pubnub = new Pubnub({
      publishKey: "pub-c-2fb4e457-60b9-4809-986c-d7d062f204cc",
      subscribeKey: "sub-c-d1012bac-8729-11e9-9f15-ba4fa582ffed",
      uuid: "momo-datasource-2022"
    });
  }

  public publish(message: any, channel = "datasource") {
    this.pubnub.publish({
      channel,
      message
    });
  }
}
