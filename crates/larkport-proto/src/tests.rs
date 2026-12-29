use std::collections::HashMap;
use std::io::Write as _;
use std::path::PathBuf;

use flate2::Compression;
use flate2::write::{DeflateEncoder, ZlibEncoder};
use larkport_types::{
    AttachmentKind, ChatType, ChatterType, MessageType, SendContent, SendMention, ThreadScope,
};
use prost::Message as _;

use crate::{
    DynamicRegistry, UnwrappedWsFrame, build_ack_frame, build_heartbeat_frame,
    decode_batch_copy_messages, decode_message_content, decode_push_messages, decode_push_sids,
    decode_rich_text, decode_rich_text_with_self, encode_send_message_request, frontier, im,
    is_raw_message_recalled, normalize_chat, normalize_contact_chatter, normalize_message,
    normalize_user_profile, packet_effective_cmd, raw_message_chat_id, unwrap_ws_frame,
    wrap_packet_frame, wrap_packet_frame_with_options,
};

#[test]
fn markdown_emphasis_preserves_text_with_native_feishu_styles() {
    let rich = crate::markdown_to_rich_text("访问 **14,926**，注册 **1,017**，*当日*", &[]);
    let wire = im::RichText::decode(rich.encode_to_vec().as_slice()).unwrap();
    let elements = wire.elements.as_ref().unwrap();
    let paragraph = &elements.dictionary[&wire.element_ids[0]];
    let mut styled = Vec::new();
    for id in &paragraph.child_ids {
        let el = &elements.dictionary[id];
        assert_eq!(el.tag(), im::RichTextElementTag::RichTextTagText);
        if !el.style.is_empty() {
            let text = im::TextProperty::decode(el.property()).unwrap();
            styled.push((text.content().to_owned(), el.style.clone()));
        }
    }
    let bold = HashMap::from([("fontWeight".to_owned(), "bold".to_owned())]);
    let italic = HashMap::from([("fontStyle".to_owned(), "italic".to_owned())]);
    assert_eq!(
        styled,
        vec![
            ("14,926".to_owned(), bold.clone()),
            ("1,017".to_owned(), bold),
            ("当日".to_owned(), italic),
        ]
    );
    assert_eq!(
        decode_rich_text(&wire).text,
        "访问 14,926，注册 1,017，当日"
    );
}

#[test]
fn styled_mentions_keep_their_at_node_and_inline_order() {
    let mention = SendMention {
        user_id: "1234".to_owned(),
        name: "小明".to_owned(),
    };
    for text in ["请 **@小明 查数**", "请 *@小明 查数*"] {
        let rich = crate::markdown_to_rich_text(text, std::slice::from_ref(&mention));
        let decoded = decode_rich_text_with_self(&rich, "1234");
        assert_eq!(decoded.text, "请 @小明 查数");
        assert_eq!(rich.at_ids.len(), 1);
        assert_eq!(decoded.mentions.len(), 1);
        assert!(decoded.mentions[0].is_me);
        let node = &rich.elements.as_ref().unwrap().dictionary[&rich.at_ids[0]];
        assert_eq!(node.tag(), im::RichTextElementTag::RichTextTagAt);
        assert!(!node.style.is_empty());
    }
}

#[test]
fn core_proto_roundtrip_smoke() {
    let pkt = frontier::Packet {
        sid: "sid-1".to_owned(),
        payload_type: frontier::PayloadType::Pb2 as i32,
        cmd: frontier::PacketCommand::PushMessages as i32,
        status: 0,
        payload: vec![1, 2, 3],
        cid: "cid-1".to_owned(),
        ..Default::default()
    };
    let frame = wrap_packet_frame(&pkt);
    assert!(frame.seqid > 0);
    assert_eq!(frame.seqid, frame.logid);
    assert!(frame.headers.iter().any(|h| h.key == "x-request-time"));
    let UnwrappedWsFrame::Packet {
        packet: decoded_pkt,
        ..
    } = unwrap_ws_frame(&frame.encode_to_vec()).unwrap()
    else {
        panic!("预期解包为 Packet 帧");
    };
    assert_eq!(decoded_pkt, pkt);

    // 验证字段 11（command）作为扩展命令号的回退语义
    let ext_pkt = frontier::Packet {
        cmd: 0,
        command: 11021,
        ..Default::default()
    };
    assert_eq!(packet_effective_cmd(&ext_pkt), 11021);
}

#[test]
fn dynamic_registry_embedded_and_dir_roundtrip() {
    let registry = DynamicRegistry::load_embedded().unwrap();
    assert!(registry.commands().len() >= 24);

    // 分别按真实线上数字 ID、标准名称与别名解析命令。
    let by_num = registry.resolve_command("44").unwrap();
    let by_name = registry.resolve_command("PullChatMembers").unwrap();
    let by_alias = registry
        .resolve_command("chats.PullChatChattersRequest")
        .unwrap();
    let by_compat_alias = registry
        .resolve_command("chats.PullChatMembersRequest")
        .unwrap();
    assert_eq!(by_num.cmd, 44);
    assert_eq!(by_name.cmd, 44);
    assert_eq!(by_alias.cmd, 44);
    assert_eq!(by_compat_alias.cmd, 44);

    // 基于真实 proto/generated/descriptor.bin 验证请求编码与响应解码往返。
    let req_json = serde_json::json!({
        "chatId": "chat-999",
        "needChatters": true,
        "cursor": 0,
        "limit": 50
    });
    let (cmd, req_bytes) = registry
        .encode_json_request("chats.PullChatChattersRequest", &req_json)
        .unwrap();
    assert_eq!(cmd, 44);
    assert!(!req_bytes.is_empty());

    let decoded_req = registry
        .decode_json_by_type("larkport.im.v1.PullChatMembersRequest", &req_bytes)
        .unwrap();
    assert_eq!(decoded_req["chatId"], "chat-999");
    assert_eq!(decoded_req["needChatters"], true);
    assert_eq!(decoded_req["limit"], 50);

    // 验证响应类型编解码往返（与静态 im::PullChatChattersResponse 线格式互通）。
    let mut chatters = HashMap::new();
    chatters.insert(
        "u1".to_owned(),
        im::Chatter {
            id: "u1".to_owned(),
            name: "张三".to_owned(),
            chatter_type: im::ChatterType::User as i32,
            ..Default::default()
        },
    );
    let resp_bytes = im::PullChatChattersResponse {
        chatters,
        next_cursor: 42,
        next_offset: "off-2".to_owned(),
    }
    .encode_to_vec();
    let decoded_resp = registry
        .decode_json_response("chats.PullChatChattersRequest", &resp_bytes)
        .unwrap();
    assert_eq!(decoded_resp["chatters"]["u1"]["name"], "张三");
    assert_eq!(decoded_resp["nextOffset"], "off-2");

    // 同时针对实际 proto/generated 目录验证 load_from_dir。
    let generated_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../proto/generated");
    let from_dir = DynamicRegistry::load_from_dir(&generated_dir).unwrap();
    assert_eq!(from_dir.commands().len(), registry.commands().len());
    assert_eq!(from_dir.resolve_command("PullFeedCards").unwrap().cmd, 1000);
    assert_eq!(from_dir.resolve_command("Search").unwrap().cmd, 11021);
    assert_eq!(
        from_dir.resolve_command("PullPacketsBySids").unwrap().cmd,
        12001
    );
    assert!(from_dir.resolve_command("no_such_command").is_err());

    // cmd_map.json 中的每一条命令都必须可解析，且描述符池内具备有效描述符。
    for spec in registry.commands() {
        let resolved = registry.resolve_command(&spec.cmd.to_string()).unwrap();
        assert_eq!(resolved.name, spec.name);
        if spec.request_type.is_some() {
            let (cmd_id, bytes) = registry
                .encode_json_request(&spec.name, &serde_json::json!({}))
                .unwrap();
            assert_eq!(cmd_id, spec.cmd);
            let _ = bytes;
        }
        if spec.response_type.is_some() {
            let decoded = registry.decode_json_response(&spec.name, &[]).unwrap();
            assert!(decoded.is_object());
        }
    }
}

#[test]
fn frontier_frame_gzip_deflate_zlib_identity_and_json_control() {
    let inner_pkt = frontier::Packet {
        sid: "sid-abc".to_owned(),
        payload_type: frontier::PayloadType::Pb2 as i32,
        cmd: frontier::PacketCommand::PushMessages as i32,
        status: 0,
        payload: b"hello-pb".to_vec(),
        cid: "cid-1".to_owned(),
        ..Default::default()
    };

    // 1. Gzip 压缩帧
    let gz_frame = wrap_packet_frame_with_options(&inner_pkt, 11, 22, 1, 1, true).unwrap();
    assert_eq!(gz_frame.payload_encoding, "gzip");
    let UnwrappedWsFrame::Packet { packet, .. } =
        unwrap_ws_frame(&gz_frame.encode_to_vec()).unwrap()
    else {
        panic!("预期解包为 Gzip 压缩数据包");
    };
    assert_eq!(packet, inner_pkt);

    // 2. Zlib 压缩帧
    let raw_pkt = inner_pkt.encode_to_vec();
    let mut zlib_enc = ZlibEncoder::new(Vec::new(), Compression::default());
    zlib_enc.write_all(&raw_pkt).unwrap();
    let zlib_frame = frontier::Frame {
        seqid: 12,
        payload_encoding: "zlib".to_owned(),
        payload_type: "pb".to_owned(),
        payload: zlib_enc.finish().unwrap(),
        ..Default::default()
    };
    let UnwrappedWsFrame::Packet { packet, .. } =
        unwrap_ws_frame(&zlib_frame.encode_to_vec()).unwrap()
    else {
        panic!("预期解包为 Zlib 压缩数据包");
    };
    assert_eq!(packet, inner_pkt);

    // 3. 原始 Deflate 压缩帧
    let mut def_enc = DeflateEncoder::new(Vec::new(), Compression::default());
    def_enc.write_all(&raw_pkt).unwrap();
    let def_frame = frontier::Frame {
        seqid: 13,
        payload_encoding: "deflate".to_owned(),
        payload_type: "pb".to_owned(),
        payload: def_enc.finish().unwrap(),
        ..Default::default()
    };
    let UnwrappedWsFrame::Packet { packet, .. } =
        unwrap_ws_frame(&def_frame.encode_to_vec()).unwrap()
    else {
        panic!("预期解包为 Deflate 压缩数据包");
    };
    assert_eq!(packet, inner_pkt);

    // 4. 包裹在 Protobuf Frame 中的 JSON 控制帧与裸 JSON 控制帧
    let json_frame = frontier::Frame {
        seqid: 14,
        payload_type: "json".to_owned(),
        payload: br#"{"event":"connected","ok":true}"#.to_vec(),
        ..Default::default()
    };
    let UnwrappedWsFrame::JsonControl { payload, .. } =
        unwrap_ws_frame(&json_frame.encode_to_vec()).unwrap()
    else {
        panic!("预期解包为 JSON 控制帧");
    };
    assert_eq!(payload["event"], "connected");

    let UnwrappedWsFrame::JsonControl { payload: bare, .. } =
        unwrap_ws_frame(br#"{"ping":"pong"}"#).unwrap()
    else {
        panic!("预期解包为裸 JSON 控制帧");
    };
    assert_eq!(bare["ping"], "pong");

    // 5. ACK 帧与心跳帧构造器
    let ack = build_ack_frame("sid-ack-7");
    let UnwrappedWsFrame::Packet {
        packet: ack_pkt, ..
    } = unwrap_ws_frame(&ack.encode_to_vec()).unwrap()
    else {
        panic!("预期解包为 ACK 数据包");
    };
    assert_eq!(ack_pkt.cmd, frontier::PacketCommand::Ack as i32);
    assert_eq!(ack_pkt.sid, "sid-ack-7");

    let hb = build_heartbeat_frame();
    let UnwrappedWsFrame::Packet { packet: hb_pkt, .. } =
        unwrap_ws_frame(&hb.encode_to_vec()).unwrap()
    else {
        panic!("预期解包为心跳数据包");
    };
    assert_eq!(hb_pkt.cmd, frontier::PacketCommand::Heartbeat as i32);
}

#[test]
fn decode_push_messages_sids_and_batch_copy() {
    let text_content = im::TextContent {
        text: "hi from push".to_owned(),
        rich_text: None,
    };
    let msg = im::Message {
        id: "70001".to_owned(),
        message_type: im::MessageType::Text as i32,
        from_id: "u1".to_owned(),
        create_time: 1_700_000_000,
        create_time_ms: 1_700_000_000_123,
        content: text_content.encode_to_vec(),
        channel_id: "c1".to_owned(),
        position: 5,
        ..Default::default()
    };
    assert_eq!(raw_message_chat_id(&msg), "c1");

    let mut messages = HashMap::new();
    messages.insert("70001".to_owned(), msg.clone());
    let mut messages_at_me = HashMap::new();
    messages_at_me.insert("70001".to_owned(), true);
    let push = im::PushMessagesRequest {
        messages,
        messages_at_me,
        ..Default::default()
    };
    let decoded_push = decode_push_messages(&push.encode_to_vec()).unwrap();
    assert_eq!(decoded_push.messages.len(), 1);
    assert_eq!(decoded_push.messages_at_me.get("70001"), Some(&true));

    // 分别从 Gzip 封装帧和原始 Packet 中提取 Push SID 列表（含 int64 compacted_sids）。
    let sid_pkt = frontier::Packet {
        sid: "10001".to_owned(),
        cmd: frontier::PacketCommand::PushDeferredSid as i32,
        compacted_sids: vec![10002, 10003, 10001],
        ..Default::default()
    };
    let sid_frame = wrap_packet_frame_with_options(&sid_pkt, 1, 0, 1, 1, true).unwrap();
    let sids_from_frame = decode_push_sids(&sid_frame.encode_to_vec()).unwrap();
    assert_eq!(sids_from_frame, vec!["10001", "10002", "10003"]);

    let sids_from_pkt = decode_push_sids(&sid_pkt.encode_to_vec()).unwrap();
    assert_eq!(sids_from_pkt, vec!["10001", "10002", "10003"]);

    // 批量转发消息推送（cmd=134，message_ids 为 repeated int64）。
    let batch = im::PushBatchCopyMessages {
        message_ids: vec![70001, 70002, 70003],
        feed_card: Some(im::FeedCard {
            id: "c1".to_owned(),
            entity_type: 1,
            ..Default::default()
        }),
        last_message: Some(msg),
    };
    let decoded_batch = decode_batch_copy_messages(&batch.encode_to_vec()).unwrap();
    assert_eq!(decoded_batch.message_ids, vec![70001, 70002, 70003]);
    assert_eq!(decoded_batch.last_message.unwrap().id, "70001");
}

#[test]
fn rich_text_extracts_all_embedded_media_and_mentions_without_drop() {
    let mut dictionary = HashMap::new();
    dictionary.insert(
        "p1".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagP as i32),
            property: Some(Vec::new()),
            child_ids: vec![
                "at1".to_owned(),
                "t1".to_owned(),
                "img1".to_owned(),
                "img2".to_owned(),
                "codev2".to_owned(),
                "md1".to_owned(),
            ],
            ..Default::default()
        },
    );
    dictionary.insert(
        "at1".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagAt as i32),
            property: Some(
                im::AtProperty {
                    user_id: Some("u_me".to_owned()),
                    content: Some("@李四".to_owned()),
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );
    dictionary.insert(
        "t1".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagText as i32),
            property: Some(
                im::TextProperty {
                    content: Some(" 请看三张截图和附件".to_owned()),
                    i18n_key: String::new(),
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );
    dictionary.insert(
        "img1".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagImg as i32),
            property: Some(
                im::ImageProperty {
                    origin_key: "img_v3_first".to_owned(),
                    origin_width: 1920,
                    origin_height: 1080,
                    origin_size: 12345,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );
    dictionary.insert(
        "img2".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagImg as i32),
            property: Some(
                im::ImageProperty {
                    image: Some(im::ImageSetV2 {
                        image_key: "img_v3_second".to_owned(),
                        ..Default::default()
                    }),
                    width: 800,
                    height: 600,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );
    dictionary.insert(
        "codev2".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagCodeBlockV2 as i32),
            property: Some(
                im::CodeBlockV2Property {
                    language: 52, // rust
                    contents: vec![im::CodeBlockV2LineContent {
                        contents: vec![im::CodeBlockV2Segment {
                            content: "fn main() {}".to_owned(),
                        }],
                    }],
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );
    dictionary.insert(
        "md1".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagMarkdown as i32),
            property: Some(
                im::MarkdownProperty {
                    content: "**Markdown正文**".to_owned(),
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );
    // 仅列在 `image_ids` 中的孤立图片、`media_ids` 中的视频，以及仅存在于 dictionary 中的表情。
    dictionary.insert(
        "img3_orphan".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagImg as i32),
            property: Some(
                im::ImageProperty {
                    origin_key: "img_v3_third".to_owned(),
                    origin_width: 640,
                    origin_height: 480,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );
    dictionary.insert(
        "vid1".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagMedia as i32),
            property: Some(
                im::MediaProperty {
                    key: "media_key_1".to_owned(),
                    name: "demo.mp4".to_owned(),
                    size: 99999,
                    mime: "video/mp4".to_owned(),
                    duration: 4200,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );
    dictionary.insert(
        "emo1".to_owned(),
        im::RichTextElement {
            tag: Some(im::RichTextElementTag::RichTextTagEmotion as i32),
            property: Some(
                im::EmotionProperty {
                    key: "OK".to_owned(),
                }
                .encode_to_vec(),
            ),
            ..Default::default()
        },
    );

    let rt = im::RichText {
        element_ids: vec!["p1".to_owned()],
        inner_text: Some("fallback".to_owned()),
        elements: Some(im::RichTextElements { dictionary }),
        image_ids: vec!["img3_orphan".to_owned()],
        media_ids: vec!["vid1".to_owned()],
        ..Default::default()
    };

    let decoded = decode_rich_text_with_self(&rt, "u_me");
    assert_eq!(decoded.mentions.len(), 1);
    assert_eq!(decoded.mentions[0].user_id, "u_me");
    assert_eq!(decoded.mentions[0].name, "李四");
    assert!(decoded.mentions[0].is_me);

    // 必须完整保留全部 5 个媒体附件（3 张图片 + 1 个视频 + 1 个表情）。
    assert_eq!(decoded.attachments.len(), 5);
    assert_eq!(decoded.attachments[0].kind, AttachmentKind::Image);
    assert_eq!(decoded.attachments[0].media_key, "img_v3_first");
    assert_eq!(decoded.attachments[1].media_key, "img_v3_second");
    assert_eq!(decoded.attachments[2].media_key, "img_v3_third");
    assert_eq!(decoded.attachments[3].kind, AttachmentKind::Media);
    assert_eq!(decoded.attachments[3].media_key, "media_key_1");
    assert_eq!(decoded.attachments[4].kind, AttachmentKind::Sticker);
    assert_eq!(decoded.attachments[4].media_key, "OK");

    assert!(decoded.text.contains("@李四"));
    assert!(decoded.text.contains("```rust\nfn main() {}\n```"));
    assert!(decoded.text.contains("**Markdown正文**"));
    assert!(decoded.text.contains("[图片 #1]"));
    assert!(decoded.text.contains("[图片 #2]"));
    assert!(decoded.text.contains("[图片 #3]"));
    assert!(decoded.text.contains("[视频 #4]"));

    let decoded_plain = decode_rich_text(&rt);
    assert_eq!(decoded_plain.attachments.len(), 5);
    assert!(!decoded_plain.mentions[0].is_me);
}

#[test]
fn decode_all_message_content_types() {
    // 图片 v1
    let img_v1 = im::ImageContent {
        image: Some(im::ImageSet {
            key: "img_v1_k".to_owned(),
            origin: Some(im::ImageMeta {
                key: "img_v1_origin".to_owned(),
                width: 1024,
                height: 768,
                size: 2048,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let c_img1 = decode_message_content(5, &img_v1.encode_to_vec()).unwrap();
    assert_eq!(c_img1.attachments.len(), 1);
    assert_eq!(c_img1.attachments[0].media_key, "img_v1_origin");
    assert_eq!(c_img1.attachments[0].width, Some(1024));
    assert!(!c_img1.attachments[0].encrypted);

    // 普通 V3 CDN 图片（ImageSetV2 自带标准传输 crypto 元数据，但服务端透明解密，不应误标为加密图片）
    let pb_img_v2 = im::ImageContent {
        image_v2: Some(im::ImageSetV2 {
            image_key: "img_v3_02187_normal_key".to_owned(),
            crypto: vec![1, 2, 3, 4],
            images: vec![
                im::ImageAttribute {
                    crop_type: 5, // THUMB_WEBP
                    attribute: Some(im::ImageBaseAttribute {
                        width: 304,
                        height: 500,
                        exif_orientation: 0,
                    }),
                },
                im::ImageAttribute {
                    crop_type: 1, // ORIGIN
                    attribute: Some(im::ImageBaseAttribute {
                        width: 1400,
                        height: 2300,
                        exif_orientation: 0,
                    }),
                },
            ],
            ..Default::default()
        }),
        ..Default::default()
    };
    let c_img2 = decode_message_content(5, &pb_img_v2.encode_to_vec()).unwrap();
    assert_eq!(c_img2.attachments.len(), 1);
    assert_eq!(c_img2.attachments[0].media_key, "img_v3_02187_normal_key");
    assert_eq!(c_img2.attachments[0].width, Some(1400));
    assert_eq!(c_img2.attachments[0].height, Some(2300));
    assert!(!c_img2.attachments[0].encrypted);
    assert_eq!(c_img2.text, "[图片 #1]");

    // 真实端到端加密图片（enc_ 前缀或 Message.is_encrypted=true）应标记为加密图片
    let pb_img_enc = im::ImageContent {
        image_v2: Some(im::ImageSetV2 {
            image_key: "enc_img_secret_key".to_owned(),
            crypto: vec![1, 2, 3, 4],
            ..Default::default()
        }),
        ..Default::default()
    };
    let c_img_enc = decode_message_content(5, &pb_img_enc.encode_to_vec()).unwrap();
    assert!(c_img_enc.attachments[0].encrypted);
    assert!(c_img_enc.text.contains("加密图片"));

    let (_, c_img_e2ee) =
        crate::decode_message_content_full(5, &pb_img_v2.encode_to_vec(), "", true).unwrap();
    assert!(c_img_e2ee.attachments[0].encrypted);
    assert!(c_img_e2ee.text.contains("加密图片"));

    // 文件
    let file_pb = im::FileContent {
        key: "file_123".to_owned(),
        name: "report.pdf".to_owned(),
        size: 8192,
        mime: "application/pdf".to_owned(),
        source: 2,
        ..Default::default()
    };
    let c_file = decode_message_content(3, &file_pb.encode_to_vec()).unwrap();
    assert_eq!(c_file.attachments[0].kind, AttachmentKind::File);
    assert_eq!(
        c_file.attachments[0].filename.as_deref(),
        Some("report.pdf")
    );

    // 视频媒体
    let media_pb = im::MediaContent {
        key: "vid_123".to_owned(),
        name: "clip.mp4".to_owned(),
        size: 65536,
        mime: "video/mp4".to_owned(),
        duration: 12000,
        ..Default::default()
    };
    let c_media = decode_message_content(15, &media_pb.encode_to_vec()).unwrap();
    assert_eq!(c_media.attachments[0].kind, AttachmentKind::Media);

    // 语音
    let audio_pb = im::AudioContent {
        key: "aud_1".to_owned(),
        duration: 3400,
        size: 1200,
        audio_recognition: Some(im::AudioRecognition {
            recognition_result: "明天开会".to_owned(),
            is_finish: true,
            rich_text: None,
        }),
        ..Default::default()
    };
    let c_audio = decode_message_content(7, &audio_pb.encode_to_vec()).unwrap();
    assert_eq!(c_audio.attachments[0].kind, AttachmentKind::Audio);
    assert!(c_audio.text.contains("明天开会"));

    // 表情包
    let sticker_pb = im::StickerContent {
        key: "stk_1".to_owned(),
        sticker_id: "sid_1".to_owned(),
        width: 240,
        height: 240,
        ..Default::default()
    };
    let c_sticker = decode_message_content(10, &sticker_pb.encode_to_vec()).unwrap();
    assert_eq!(c_sticker.attachments[0].kind, AttachmentKind::Sticker);
    assert_eq!(c_sticker.attachments[0].media_key, "stk_1");

    // 含内嵌图片的卡片消息
    let card_pb = im::CardContent {
        card_header: Some(im::CardHeader {
            title: "发布告警".to_owned(),
            ..Default::default()
        }),
        json_card: serde_json::json!({
            "header": {"title": {"content": "发布告警"}},
            "elements": [
                {"tag": "markdown", "content": "服务 `pay-api` P99 升高"},
                {"tag": "img", "img_key": "img_card_chart"}
            ]
        })
        .to_string(),
        ..Default::default()
    };
    let c_card = decode_message_content(14, &card_pb.encode_to_vec()).unwrap();
    assert_eq!(c_card.title.as_deref(), Some("发布告警"));
    assert!(c_card.card.is_some());
    assert_eq!(c_card.attachments.len(), 1);
    assert_eq!(c_card.attachments[0].media_key, "img_card_chart");

    // 递归合并转发（2 层嵌套）
    let leaf_msg = im::Message {
        id: "leaf-1".to_owned(),
        message_type: im::MessageType::Text as i32,
        from_id: "u2".to_owned(),
        create_time: 1_700_000_100,
        content: im::TextContent {
            text: "底层消息正文".to_owned(),
            rich_text: None,
        }
        .encode_to_vec(),
        ..Default::default()
    };
    let inner_mf = im::MergeForwardContent {
        messages: vec![leaf_msg],
        group_chat_name: "子群".to_owned(),
        ..Default::default()
    };
    let outer_nested = im::Message {
        id: "mid-1".to_owned(),
        message_type: im::MessageType::MergeForward as i32,
        from_id: "u1".to_owned(),
        create_time: 1_700_000_200,
        content: inner_mf.encode_to_vec(),
        ..Default::default()
    };
    let mut chatters = HashMap::new();
    chatters.insert(
        "u1".to_owned(),
        im::MergeForwardChatterInfo {
            id: "u1".to_owned(),
            name: "张三".to_owned(),
            chatter_type: im::ChatterType::User as i32,
        },
    );
    let outer_mf = im::MergeForwardContent {
        messages: vec![outer_nested],
        chatters,
        group_chat_name: "研发大群".to_owned(),
        ..Default::default()
    };
    let c_mf = decode_message_content(11, &outer_mf.encode_to_vec()).unwrap();
    assert!(c_mf.merge_forward.is_some());
    assert!(c_mf.text.contains("研发大群"));
    assert!(c_mf.text.contains("底层消息正文"));
    let mf = c_mf.merge_forward.unwrap();
    assert_eq!(mf.messages.len(), 1);
    assert_eq!(mf.messages[0].sender.name.as_deref(), Some("张三"));
    assert_eq!(mf.messages[0].sender.chatter_type, ChatterType::User);

    // 覆盖位置(20)、系统消息(6)、个人名片(23)、群名片(9)、日程(12/16)、视频会议(19)、邮件(8)、红包(17)
    let c_loc = decode_message_content(
        20,
        &im::LocationContent {
            location_description: Some(im::LocationDescription {
                name: "科技广场".to_owned(),
                description: "北京市海淀区".to_owned(),
            }),
            longitude: "116.32".to_owned(),
            latitude: "39.98".to_owned(),
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(c_loc.text.contains("[位置]"));
    assert!(c_loc.text.contains("科技广场"));

    let mut sys_vals = HashMap::new();
    sys_vals.insert("user".to_owned(), "王五".to_owned());
    let c_sys = decode_message_content(
        6,
        &im::SystemContent {
            message_template: "{user} 加入了群聊".to_owned(),
            contents: sys_vals,
            system_type: 7,
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert_eq!(c_sys.text, "王五 加入了群聊");

    let c_user_card = decode_message_content(
        23,
        &im::ShareUserCardContent {
            user_id: "u99".to_owned(),
            name: "赵六".to_owned(),
            en_us_name: String::new(),
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(c_user_card.text.contains("赵六"));

    let c_group_card = decode_message_content(
        9,
        &im::ShareGroupChatContent {
            chat: Some(im::Chat {
                id: "c88".to_owned(),
                name: "架构讨论群".to_owned(),
                ..Default::default()
            }),
            chat_id: "c88".to_owned(),
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(c_group_card.text.contains("架构讨论群"));

    let c_cal12 =
        decode_message_content(12, r#"{"summary":"周例会","location":"3F-A1"}"#.as_bytes())
            .unwrap();
    assert!(c_cal12.text.contains("周例会"));
    let c_cal16 = decode_message_content(16, r#"{"summary":"架构评审"}"#.as_bytes()).unwrap();
    assert!(c_cal16.text.contains("架构评审"));

    let c_vc = decode_message_content(
        19,
        &im::VideoChatContent {
            video_type: 1,
            meeting_card: Some(im::MeetingCard {
                meeting_id: "m-1".to_owned(),
                topic: "线上复盘".to_owned(),
                meet_number: "123 456 789".to_owned(),
            }),
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(c_vc.text.contains("[视频会议]"));
    assert!(c_vc.text.contains("线上复盘"));

    let c_email = decode_message_content(
        8,
        &im::EmailContent {
            title: "季度报告".to_owned(),
            text: "请查收附件".to_owned(),
            rich_text: None,
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(c_email.text.contains("季度报告"));

    let c_hongbao = decode_message_content(
        17,
        &im::HongbaoContent {
            id: 9001,
            subject: "恭喜发财".to_owned(),
            hongbao_type: 1,
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(c_hongbao.text.contains("[红包]"));
    assert!(c_hongbao.text.contains("恭喜发财"));
}

#[test]
fn normalize_message_chat_and_encode_send_message_roundtrip() {
    // 验证自聊（P2P + member_count == 1）与话题群（ChatMode::ThreadV2）识别
    let self_chat = normalize_chat(&im::Chat {
        id: "7000000000000002002".to_owned(),
        chat_type: im::ChatType::P2p as i32,
        member_count: 1,
        last_message_position: 12,
        ..Default::default()
    });
    assert!(self_chat.summary.is_self_chat);
    assert_eq!(self_chat.summary.chat_type, ChatType::P2p);
    assert_eq!(self_chat.last_position, 12);

    let thread_chat = normalize_chat(&im::Chat {
        id: "c_thread".to_owned(),
        chat_type: im::ChatType::Group as i32,
        chat_mode: im::ChatMode::ThreadV2 as i32,
        name: "话题群".to_owned(),
        member_count: 10,
        ..Default::default()
    });
    assert!(thread_chat.summary.is_thread_chat);
    assert!(!thread_chat.summary.is_self_chat);

    // 验证撤回判定（is_removed / is_no_trace_removed / status == DELETED）
    assert!(is_raw_message_recalled(&im::Message {
        is_removed: true,
        ..Default::default()
    }));
    assert!(is_raw_message_recalled(&im::Message {
        status: im::MessageStatus::Deleted as i32,
        ..Default::default()
    }));
    assert!(!is_raw_message_recalled(&im::Message {
        status: im::MessageStatus::Normal as i32,
        ..Default::default()
    }));

    let mentions = vec![SendMention {
        user_id: "7000000000000001001".to_owned(),
        name: "张三".to_owned(),
    }];
    let req = encode_send_message_request(
        "chat-100",
        &SendContent::Markdown {
            title: Some("排查结论".to_owned()),
            text: "# 根因\n@张三 连接池耗尽，详见 [文档](https://example.com) 与 `pool_size=32`\n```rust\nlet x = 1;\n```"
                .to_owned(),
            mentions,
        },
        "cid-001",
        Some("root-1"),
        Some("parent-1"),
        true,
        true,
    )
    .unwrap();

    assert_eq!(req.message_type, im::MessageType::Post as i32);
    assert_eq!(req.chat_id, "chat-100");
    assert_eq!(req.cid, "cid-001");
    assert_eq!(req.root_id, "root-1");
    assert_eq!(req.parent_id, "parent-1");
    assert!(req.is_notified);
    assert!(req.send_to_chat);
    assert_eq!(req.version, 1);
    assert!(req.is_reply_in_thread);
    assert_eq!(req.at_user_id_list, vec![7000000000000001001]);

    let put_content = req
        .content
        .expect("PutMessageRequest 必须携带结构化 Content");
    assert_eq!(put_content.title, "排查结论");
    // 验证 proto2 required 字段（RichText.inner_text 与块元素空 property）在线格式中显式存在。
    let rt_ref = put_content.rich_text.as_ref().expect("必须携带 rich_text");
    assert!(rt_ref.inner_text.is_some());
    for el in rt_ref
        .elements
        .as_ref()
        .expect("必须携带 elements")
        .dictionary
        .values()
    {
        assert!(el.tag.is_some());
        assert!(
            el.property.is_some(),
            "每个 RichTextElement（含段落/标题块）都必须显式编码 property 字段"
        );
    }
    let post_wire = im::PostContent {
        title: put_content.title,
        text: put_content.text,
        rich_text: put_content.rich_text,
        ..Default::default()
    }
    .encode_to_vec();

    // 将 PostContent 线字节送回 normalize_message，验证完整往返与 channel_id 回退。
    let raw_msg = im::Message {
        id: "msg-500".to_owned(),
        message_type: req.message_type,
        from_id: "u_sender".to_owned(),
        create_time: 1_700_000_000,
        create_time_ms: 1_700_000_000_123,
        content: post_wire,
        channel_id: req.chat_id,
        position: 42,
        root_id: req.root_id,
        parent_id: req.parent_id,
        cid: req.cid,
        at_user_id_list: req.at_user_id_list,
        ..Default::default()
    };

    let normalized = normalize_message(&raw_msg, false, true, "7000000000000001001");
    assert_eq!(normalized.msg_type, MessageType::Post);
    assert_eq!(normalized.chat.chat_id, "chat-100");
    assert_eq!(normalized.position, Some(42));
    assert_eq!(normalized.chat.chat_type, ChatType::TopicGroup);
    assert!(normalized.chat.is_thread_chat);
    assert_eq!(normalized.thread.scope, ThreadScope::Topic);
    assert_eq!(normalized.thread.reply_anchor.as_deref(), Some("root-1"));
    assert!(normalized.flags.at_me);
    assert_eq!(normalized.content.title.as_deref(), Some("排查结论"));
    assert_eq!(normalized.content.mentions.len(), 1);
    assert_eq!(
        normalized.content.mentions[0].user_id,
        "7000000000000001001"
    );
    assert!(normalized.content.mentions[0].is_me);
    assert!(normalized.content.text.contains("@张三"));
    assert!(normalized.content.text.contains("https://example.com"));
    assert!(normalized.content.text.contains("let x = 1;"));

    // 同时验证图片、文件、普通引用回复、话题群发新话题的 PutMessageRequest 编码，以及撤回/引用/子话题归一化。
    let quote_req = encode_send_message_request(
        "chat-normal",
        &SendContent::Text {
            text: "主时间线引用回复".to_owned(),
            mentions: Vec::new(),
        },
        "cid-quote",
        Some("root-a"),
        Some("parent-b"),
        false,
        false,
    )
    .unwrap();
    assert_eq!(quote_req.root_id, "root-a");
    assert_eq!(quote_req.parent_id, "parent-b");
    assert!(!quote_req.is_reply_in_thread);
    assert!(!quote_req.is_thread_group_topic);

    let topic_starter_req = encode_send_message_request(
        "chat-topic",
        &SendContent::Text {
            text: "话题群顶层新话题".to_owned(),
            mentions: Vec::new(),
        },
        "cid-topic-start",
        None,
        None,
        true,
        false,
    )
    .unwrap();
    assert!(topic_starter_req.is_thread_group_topic);
    assert!(!topic_starter_req.is_reply_in_thread);

    // 飞书普通消息自带 thread_id == id，以及主时间线引用回复（position > 0），均属于 ThreadScope::Chat
    let plain_with_self_tid = normalize_message(
        &im::Message {
            id: "m-100".to_owned(),
            message_type: im::MessageType::Text as i32,
            channel_id: "c-normal".to_owned(),
            position: 10,
            thread_id: "m-100".to_owned(),
            content: im::TextContent {
                text: "普通文本".to_owned(),
                rich_text: None,
            }
            .encode_to_vec(),
            ..Default::default()
        },
        false,
        false,
        "u-self",
    );
    assert_eq!(plain_with_self_tid.thread.scope, ThreadScope::Chat);
    assert_eq!(plain_with_self_tid.thread.reply_anchor, None);

    let main_quote_msg = normalize_message(
        &im::Message {
            id: "m-101".to_owned(),
            message_type: im::MessageType::Text as i32,
            channel_id: "c-normal".to_owned(),
            position: 11,
            root_id: "m-100".to_owned(),
            parent_id: "m-100".to_owned(),
            thread_id: "m-100".to_owned(),
            content: im::TextContent {
                text: "引用回复".to_owned(),
                rich_text: None,
            }
            .encode_to_vec(),
            ..Default::default()
        },
        false,
        false,
        "u-self",
    );
    assert_eq!(main_quote_msg.thread.scope, ThreadScope::Chat);
    assert_eq!(main_quote_msg.thread.reply_anchor, None);
    assert_eq!(main_quote_msg.thread.root_id.as_deref(), Some("m-100"));
    assert_eq!(main_quote_msg.thread.parent_id.as_deref(), Some("m-100"));

    // 普通群中的子话题回复（position <= 0 且带 root_id）属于 ThreadScope::Topic
    let sub_thread_msg = normalize_message(
        &im::Message {
            id: "m-102".to_owned(),
            message_type: im::MessageType::Text as i32,
            channel_id: "c-normal".to_owned(),
            position: -3,
            root_id: "m-100".to_owned(),
            parent_id: "m-100".to_owned(),
            thread_id: "m-100".to_owned(),
            content: im::TextContent {
                text: "子话题内跟进".to_owned(),
                rich_text: None,
            }
            .encode_to_vec(),
            ..Default::default()
        },
        false,
        false,
        "u-self",
    );
    assert_eq!(sub_thread_msg.position, None);
    assert_eq!(sub_thread_msg.thread.scope, ThreadScope::Topic);
    assert_eq!(sub_thread_msg.thread.reply_anchor.as_deref(), Some("m-100"));

    // 历史拉取中的已撤回消息不应解码成空正文或幽灵附件，必须标明 recalled=true 与 "[消息已撤回]"
    let recalled_msg = normalize_message(
        &im::Message {
            id: "m-103".to_owned(),
            message_type: im::MessageType::File as i32,
            channel_id: "c-normal".to_owned(),
            position: 12,
            status: im::MessageStatus::Deleted as i32,
            content: Vec::new(),
            ..Default::default()
        },
        false,
        false,
        "u-self",
    );
    assert!(recalled_msg.flags.recalled);
    assert_eq!(recalled_msg.content.text, "[消息已撤回]");
    assert!(recalled_msg.content.attachments.is_empty());

    let img_req = encode_send_message_request(
        "chat-100",
        &SendContent::Image {
            media_key: "img_v3_xyz".to_owned(),
        },
        "cid-002",
        None,
        None,
        false,
        false,
    )
    .unwrap();
    assert_eq!(img_req.message_type, im::MessageType::Image as i32);
    let img_content = img_req.content.unwrap();
    assert_eq!(img_content.image_key, "img_v3_xyz");
    assert_eq!(img_content.crypto_token, "img_v3_xyz");
    assert!(img_content.is_origin_source);

    let file_req = encode_send_message_request(
        "chat-100",
        &SendContent::File {
            media_key: "file_v3_abc".to_owned(),
            filename: "bundle.tar.gz".to_owned(),
            size: Some(4096),
            mime: Some("application/gzip".to_owned()),
        },
        "cid-003",
        None,
        None,
        false,
        false,
    )
    .unwrap();
    assert_eq!(file_req.message_type, im::MessageType::File as i32);
    let file_content = file_req.content.unwrap();
    assert_eq!(file_content.file_key, "file_v3_abc");
    assert_eq!(file_content.file_name, "bundle.tar.gz");
    assert_eq!(file_content.file_size, 4096);
    assert_eq!(file_content.file_mime, "application/gzip");

    let card_req = encode_send_message_request(
        "chat-100",
        &SendContent::ShareUser {
            user_id: "7663347550153362389".to_owned(),
        },
        "cid-004",
        None,
        None,
        false,
        false,
    )
    .unwrap();
    assert_eq!(card_req.message_type, im::MessageType::ShareUserCard as i32);
    let card_content = card_req.content.unwrap();
    assert_eq!(card_content.share_user_id, "7663347550153362389");
    assert!(card_content.is_notified);
}

#[test]
fn contact_profile_and_alias_commands_roundtrip_and_normalize() {
    let registry = DynamicRegistry::load_embedded().unwrap();
    for (alias, expected_cmd) in [
        ("chats.PullContactsRequest", 5008),
        ("users.PullUserProfileRequest", 5017),
        ("users.BatchPullUserProfileRequest", 5026),
        ("users.PatchUserMemoRequest", 5036),
        ("users.PutUserAliasRequest", 5400),
    ] {
        let spec = registry.resolve_command(alias).unwrap();
        assert_eq!(spec.cmd, expected_cmd);
    }

    // 验证清空备注（空字符串）在 optional name 字段下仍会显式编码，不被 proto3 默认值省略。
    let (cmd, clear_bytes) = registry
        .encode_json_request(
            "users.PutUserAliasRequest",
            &serde_json::json!({"targetId": "7656700569477762022", "name": ""}),
        )
        .unwrap();
    assert_eq!(cmd, 5400);
    let decoded_clear = im::PutUserAliasRequest::decode(clear_bytes.as_slice()).unwrap();
    assert_eq!(decoded_clear.target_id, 7656700569477762022);
    assert_eq!(decoded_clear.name.as_deref(), Some(""));

    let contact = normalize_contact_chatter(&im::Chatter {
        id: "7001".to_owned(),
        name: "夕夕-lindongdong".to_owned(),
        en_us_name: "林冬冬".to_owned(),
        alias: "夕夕（林冬冬）".to_owned(),
        enterprise_email: "ldd@example.com".to_owned(),
        tenant_id: "t1".to_owned(),
        chatter_type: im::ChatterType::User as i32,
        ..Default::default()
    });
    assert_eq!(contact.user_id, "7001");
    assert_eq!(contact.en_name.as_deref(), Some("林冬冬"));
    assert_eq!(contact.email.as_deref(), Some("ldd@example.com"));

    let mut i18n_names = std::collections::HashMap::new();
    i18n_names.insert("zh_cn".to_owned(), "林冬冬".to_owned());
    let profile = normalize_user_profile(
        "7001",
        &im::PullUserProfileResponse {
            target_user_id: 7001,
            name: "夕夕-lindongdong".to_owned(),
            en_name: "林冬冬".to_owned(),
            tenant_i18n_name: Some(im::I18nVal {
                default_val: "苏州信大卓宸".to_owned(),
                ..Default::default()
            }),
            i18n_info: Some(im::UserProfileI18nInfo {
                international_name: i18n_names,
                ..Default::default()
            }),
            is_friend: true,
            contact_token: "tok_abc".to_owned(),
            ..Default::default()
        },
    );
    assert_eq!(profile.user_id, "7001");
    assert_eq!(profile.tenant_name.as_deref(), Some("苏州信大卓宸"));
    assert_eq!(
        profile.international_name.get("zh_cn").map(String::as_str),
        Some("林冬冬")
    );
    assert_eq!(profile.contact_token.as_deref(), Some("tok_abc"));
    assert!(profile.is_friend);
}
