import { EventEmitter } from "stream";

export interface EventListener {
  listen: () => void;
}

type EventReceiver = EventListener & EventEmitter;

export default EventReceiver;
