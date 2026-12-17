//! 基于 `protox` + `prost-build` 编译的静态 Protobuf 定义、
//! 动态 `prost-reflect` 命令注册表、Frontier 帧辅助工具、富文本/消息内容编解码器，
//! 以及 LarkPort 消息规范化与编码实现。

pub mod frontier {
    include!(concat!(env!("OUT_DIR"), "/larkport.proto.frontier.rs"));
}

pub mod im {
    include!(concat!(env!("OUT_DIR"), "/larkport.proto.im.rs"));
}

pub mod content;
pub mod encode;
pub mod frame;
pub mod normalize;
pub mod registry;
pub mod richtext;

pub use content::{
    decode_message_content, decode_message_content_full, decode_message_content_with_self,
    map_message_type,
};
pub use encode::{build_plain_rich_text, encode_send_message_request, markdown_to_rich_text};
pub use frame::{
    DEFAULT_FRONTIER_METHOD, DEFAULT_FRONTIER_SERVICE, UnwrappedWsFrame, build_ack_frame,
    build_heartbeat_frame, decode_batch_copy_messages, decode_push_messages, decode_push_sids,
    extract_packet_sids, packet_effective_cmd, unwrap_ws_frame, wrap_packet_frame,
    wrap_packet_frame_with_options,
};
pub use normalize::{
    is_raw_message_recalled, normalize_chat, normalize_chatter, normalize_contact_chatter,
    normalize_message, normalize_message_with_entities, normalize_user_profile,
    raw_message_chat_id, raw_message_created_ts, raw_message_updated_ts,
};
pub use registry::{CmdMapFile, CommandSpec, DynamicRegistry};
pub use richtext::{
    DecodedRichText, decode_rich_text, decode_rich_text_full, decode_rich_text_with_self,
};

#[cfg(test)]
mod tests;
