// Realistic webpack-style chunk containing protobufjs JSON reflection schema + TS Command enum.
export const protoReflectionRoot = {
  nested: {
    larkport: {
      nested: {
        im: {
          nested: {
            v1: {
              nested: {
                DraftStatus: {
                  values: {
                    DRAFT_STATUS_ACTIVE: 1,
                    DRAFT_STATUS_ARCHIVED: 2,
                  },
                },
                PutDraftRequest: {
                  fields: {
                    chatId: { type: "string", id: 1 },
                    contentText: { type: "string", id: 2 },
                    attachmentKeys: { rule: "repeated", type: "string", id: 3 },
                    metadata: { keyType: "string", type: "string", id: 4 },
                    status: { type: "DraftStatus", id: 5 },
                    replyTargetId: { type: "string", id: 6, options: { proto3_optional: true } },
                  },
                },
                PutDraftResponse: {
                  fields: {
                    draftId: { type: "string", id: 1 },
                    updatedAtMs: { type: "int64", id: 2 },
                  },
                },
              },
            },
          },
        },
      },
    },
  },
};

export let Command;
(function (e) {
  e[(e.PUT_MESSAGE = 5)] = "PUT_MESSAGE";
  e[(e.PUSH_MESSAGES = 6)] = "PUSH_MESSAGES";
  e[(e.PUSH_BATCH_COPY_MESSAGES = 134)] = "PUSH_BATCH_COPY_MESSAGES";
  e[(e.PUSH_SID = 6000)] = "PUSH_SID";
  e[(e.PUT_DRAFT = 7001)] = "PUT_DRAFT";
})(Command || (Command = {}));

export const rpcDispatchTable = {
  [Command.PUT_DRAFT]: {
    request: "PutDraftRequest",
    response: "PutDraftResponse",
  },
  [Command.PUSH_SID]: {
    request: "PushSidRequest",
    response: null,
  },
};
