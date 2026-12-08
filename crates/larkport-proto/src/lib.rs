//! Clean-room static protobuf definitions compiled via `protox` + `prost-build`,
//! dynamic `prost-reflect` registry, Frontier frame helpers, rich-text / content codecs,
//! and message normalization/encoding for LarkPort.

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

pub use content::{decode_message_content, decode_message_content_with_self, map_message_type};
pub use encode::{build_plain_rich_text, encode_send_message_request, markdown_to_rich_text};
pub use frame::{
    DEFAULT_FRONTIER_METHOD, DEFAULT_FRONTIER_SERVICE, UnwrappedWsFrame, build_ack_frame,
    build_heartbeat_frame, decode_batch_copy_messages, decode_push_messages, decode_push_sids,
    extract_packet_sids, wrap_packet_frame, wrap_packet_frame_with_options, unwrap_ws_frame,
};
pub use normalize::{
    normalize_chat, normalize_chatter, normalize_message, normalize_message_with_entities,
};
pub use registry::{CmdMapFile, CommandSpec, DynamicRegistry};
pub use richtext::{DecodedRichText, decode_rich_text, decode_rich_text_with_self};

#[cfg(test)]
mod tests;
