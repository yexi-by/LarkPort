// Realistic static-module protobufjs Reader/Writer codecs + plain Command table.
export const GatewayCommand = {
  PULL_PINNED_MESSAGES: 7002,
  PUT_PIN_MESSAGE: 7003,
  DELETE_PIN_MESSAGE: 7004,
};

export function PinItem() {}
PinItem.decode = function decode(reader, length) {
  const end = length === undefined ? reader.len : reader.pos + length;
  const message = { messageId: "", operatorId: "", pinTimeMs: 0, labels: {}, tags: [] };
  while (reader.pos < end) {
    const tag = reader.uint32();
    switch (tag >>> 3) {
      case 1:
        message.messageId = reader.string();
        break;
      case 2:
        message.operatorId = reader.string();
        break;
      case 3:
        message.pinTimeMs = reader.int64();
        break;
      case 4: {
        const end2 = reader.uint32() + reader.pos;
        let k = "";
        let v = "";
        while (reader.pos < end2) {
          const tag2 = reader.uint32();
          switch (tag2 >>> 3) {
            case 1:
              k = reader.string();
              break;
            case 2:
              v = reader.string();
              break;
          }
        }
        message.labels[k] = v;
        break;
      }
      case 5:
        message.tags.push(reader.string());
        break;
      default:
        reader.skipType(tag & 7);
        break;
    }
  }
  return message;
};

export class PullPinnedMessagesRequest {
  static decode(r, l) {
    const end = l === undefined ? r.len : r.pos + l;
    const m = { chatId: "", limit: 0, includeExpired: false };
    while (r.pos < end) {
      const t = r.uint32();
      switch (t >>> 3) {
        case 1:
          m.chatId = r.string();
          break;
        case 2:
          m.limit = r.int32();
          break;
        case 3:
          m.includeExpired = r.bool();
          break;
      }
    }
    return m;
  }
}

export const PullPinnedMessagesResponse = {
  decode(r, l) {
    const end = l === undefined ? r.len : r.pos + l;
    const m = { items: [], hasMore: false };
    while (r.pos < end) {
      const t = r.uint32();
      switch (t >>> 3) {
        case 1:
          m.items.push(PinItem.decode(r, r.uint32()));
          break;
        case 2:
          m.hasMore = r.bool();
          break;
      }
    }
    return m;
  },
};

function registerCommand() {}
registerCommand(7002, "PullPinnedMessages", PullPinnedMessagesRequest, PullPinnedMessagesResponse);
