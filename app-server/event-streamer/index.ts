interface EventStreamer {
  prepareChannels: (numChannels: number) => void;
  emit: (channelId: number, data: any) => void;
}
