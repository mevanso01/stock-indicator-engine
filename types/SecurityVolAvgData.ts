import { TFObject } from "./TFObject"

export type SecurityVolAvgData = {
  [minute: number]: TFObject<number>
}