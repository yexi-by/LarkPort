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
    normalize_message, unwrap_ws_frame, wrap_packet_frame, wrap_packet_frame_with_options,
};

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
    let UnwrappedWsFrame::Packet {
        packet: decoded_pkt,
        ..
    } = unwrap_ws_frame(&frame.encode_to_vec()).unwrap()
    else {
        panic!("expected packet frame");
    };
    assert_eq!(decoded_pkt, pkt);
}

#[test]
fn dynamic_registry_embedded_and_dir_roundtrip() {
    let registry = DynamicRegistry::load_embedded().unwrap();
    assert!(registry.commands().len() >= 20);

    // Resolve by numeric ID, canonical name, alias, and FQN.
    let by_num = registry.resolve_command("17").unwrap();
    let by_name = registry.resolve_command("PullChatMembers").unwrap();
    let by_alias = registry
        .resolve_command("chats.PullChatMembersRequest")
        .unwrap();
    assert_eq!(by_num.cmd, 17);
    assert_eq!(by_name.cmd, 17);
    assert_eq!(by_alias.cmd, 17);

    // Roundtrip encode request and decode response against real proto/generated/descriptor.bin.
    let req_json = serde_json::json!({
        "chatId": "chat-999",
        "cursor": "cur-1",
        "count": 50,
        "query": "alice"
    });
    let (cmd, req_bytes) = registry
        .encode_json_request("chats.PullChatMembersRequest", &req_json)
        .unwrap();
    assert_eq!(cmd, 17);
    assert!(!req_bytes.is_empty());

    let decoded_req = registry
        .decode_json_by_type("larkport.im.v1.PullChatMembersRequest", &req_bytes)
        .unwrap();
    assert_eq!(decoded_req["chatId"], "chat-999");
    assert_eq!(decoded_req["count"], 50);

    // Encode & decode response type via PullChatMembersResponse.
    let resp_json = serde_json::json!({
        "chatterIds": ["u1", "u2"],
        "nextCursor": "cur-2",
        "hasMore": true,
        "total": 2
    });
    let resp_bytes = registry
        .encode_json_by_type("larkport.im.v1.PullChatMembersResponse", &resp_json)
        .unwrap();
    let decoded_resp = registry
        .decode_json_response("chats.PullChatMembersRequest", &resp_bytes)
        .unwrap();
    assert_eq!(decoded_resp["chatterIds"], serde_json::json!(["u1", "u2"]));
    assert_eq!(decoded_resp["hasMore"], true);
    assert_eq!(decoded_resp["total"], 2);

    // Also test load_from_dir against actual proto/generated directory.
    let generated_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../proto/generated");
    let from_dir = DynamicRegistry::load_from_dir(&generated_dir).unwrap();
    assert_eq!(from_dir.commands().len(), registry.commands().len());
    assert!(from_dir.resolve_command("Search").is_ok());
    assert!(from_dir.resolve_command("no_such_command").is_err());

    // Every single command in cmd_map.json must resolve cleanly and have valid descriptors in pool.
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

    // 1. Gzip compressed frame
    let gz_frame =
        wrap_packet_frame_with_options(&inner_pkt, 11, 22, 1, 1, true).unwrap();
    assert_eq!(gz_frame.payload_encoding, "gzip");
    let UnwrappedWsFrame::Packet { packet, .. } =
        unwrap_ws_frame(&gz_frame.encode_to_vec()).unwrap()
    else {
        panic!("expected gzip packet");
    };
    assert_eq!(packet, inner_pkt);

    // 2. Zlib compressed frame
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
        panic!("expected zlib packet");
    };
    assert_eq!(packet, inner_pkt);

    // 3. Raw deflate compressed frame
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
        panic!("expected deflate packet");
    };
    assert_eq!(packet, inner_pkt);

    // 4. JSON control frame inside protobuf Frame AND bare JSON control frame
    let json_frame = frontier::Frame {
        seqid: 14,
        payload_type: "json".to_owned(),
        payload: br#"{"event":"connected","ok":true}"#.to_vec(),
        ..Default::default()
    };
    let UnwrappedWsFrame::JsonControl { payload, .. } =
        unwrap_ws_frame(&json_frame.encode_to_vec()).unwrap()
    else {
        panic!("expected json control");
    };
    assert_eq!(payload["event"], "connected");

    let UnwrappedWsFrame::JsonControl { payload: bare, .. } =
        unwrap_ws_frame(br#"{"ping":"pong"}"#).unwrap()
    else {
        panic!("expected bare json control");
    };
    assert_eq!(bare["ping"], "pong");

    // 5. ACK and Heartbeat builders
    let ack = build_ack_frame("sid-ack-7");
    let UnwrappedWsFrame::Packet {
        packet: ack_pkt, ..
    } = unwrap_ws_frame(&ack.encode_to_vec()).unwrap()
    else {
        panic!("expected ack packet");
    };
    assert_eq!(ack_pkt.cmd, frontier::PacketCommand::Ack as i32);
    assert_eq!(ack_pkt.sid, "sid-ack-7");

    let hb = build_heartbeat_frame();
    let UnwrappedWsFrame::Packet { packet: hb_pkt, .. } =
        unwrap_ws_frame(&hb.encode_to_vec()).unwrap()
    else {
        panic!("expected heartbeat packet");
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
        id: "m1".to_owned(),
        message_type: im::MessageType::Text as i32,
        from_id: "u1".to_owned(),
        create_time: 1_700_000_000_000,
        content: text_content.encode_to_vec(),
        chat_id: "c1".to_owned(),
        position: 5,
        ..Default::default()
    };
    let mut messages = HashMap::new();
    messages.insert("m1".to_owned(), msg.clone());
    let push = im::PushMessagesRequest {
        messages,
        message_ids_at_me: vec!["m1".to_owned()],
        chats: HashMap::new(),
        chatters: HashMap::new(),
    };
    let decoded_push = decode_push_messages(&push.encode_to_vec()).unwrap();
    assert_eq!(decoded_push.messages.len(), 1);
    assert_eq!(decoded_push.message_ids_at_me, vec!["m1"]);

    // Push SIDs extraction from wrapped gzipped Frame and from raw Packet.
    let sid_pkt = frontier::Packet {
        sid: "sid-main".to_owned(),
        cmd: frontier::PacketCommand::PushDeferredSid as i32,
        compacted_sids: vec![
            "sid-c1".to_owned(),
            "sid-c2".to_owned(),
            "sid-main".to_owned(),
        ],
        ..Default::default()
    };
    let sid_frame = wrap_packet_frame_with_options(&sid_pkt, 1, 0, 1, 1, true).unwrap();
    let sids_from_frame = decode_push_sids(&sid_frame.encode_to_vec()).unwrap();
    assert_eq!(sids_from_frame, vec!["sid-main", "sid-c1", "sid-c2"]);

    let sids_from_pkt = decode_push_sids(&sid_pkt.encode_to_vec()).unwrap();
    assert_eq!(sids_from_pkt, vec!["sid-main", "sid-c1", "sid-c2"]);

    // Batch copy messages (cmd=134).
    let batch = im::PushMessageForwardRequest {
        message_ids: vec!["m1".to_owned(), "m2".to_owned(), "m3".to_owned()],
        last_message: Some(msg),
        chat_id: "c1".to_owned(),
    };
    let decoded_batch = decode_batch_copy_messages(&batch.encode_to_vec()).unwrap();
    assert_eq!(decoded_batch.message_ids.len(), 3);
    assert_eq!(decoded_batch.last_message.unwrap().id, "m1");
}

#[test]
fn rich_text_extracts_all_embedded_media_and_mentions_without_drop() {
    let mut elements = HashMap::new();
    elements.insert(
        "p1".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagP as i32,
            child_ids: vec![
                "at1".to_owned(),
                "t1".to_owned(),
                "img1".to_owned(),
                "img2".to_owned(),
            ],
            ..Default::default()
        },
    );
    elements.insert(
        "at1".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagAt as i32,
            property: im::AtProperty {
                at_content: "@李四".to_owned(),
                user_id: "u_me".to_owned(),
                is_anonymous: false,
                is_all: false,
            }
            .encode_to_vec(),
            ..Default::default()
        },
    );
    elements.insert(
        "t1".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagText as i32,
            property: im::TextProperty {
                content: " 请看三张截图和附件".to_owned(),
            }
            .encode_to_vec(),
            ..Default::default()
        },
    );
    elements.insert(
        "img1".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagImg as i32,
            image_property: Some(im::ImageProperty {
                origin_key: "img_v3_first".to_owned(),
                origin_width: 1920,
                origin_height: 1080,
                mime: "image/png".to_owned(),
                size: 12345,
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    elements.insert(
        "img2".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagImg as i32,
            property: im::ImageProperty {
                origin_key: "img_v3_second".to_owned(),
                origin_width: 800,
                origin_height: 600,
                mime: "image/jpeg".to_owned(),
                size: 5432,
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        },
    );
    // Orphan image only listed in `image_ids`, plus video in `media_ids`, file & sticker in elements map.
    elements.insert(
        "img3_orphan".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagImg as i32,
            image_property: Some(im::ImageProperty {
                origin_key: "img_v3_third".to_owned(),
                origin_width: 640,
                origin_height: 480,
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    elements.insert(
        "vid1".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagMedia as i32,
            media_property: Some(im::MediaProperty {
                key: "media_key_1".to_owned(),
                name: "demo.mp4".to_owned(),
                size: 99999,
                mime: "video/mp4".to_owned(),
                duration_ms: 4200,
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    elements.insert(
        "file1".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagFile as i32,
            file_property: Some(im::FileProperty {
                key: "file_key_1".to_owned(),
                name: "trace.log".to_owned(),
                size: 4096,
                mime: "text/plain".to_owned(),
                encrypted: false,
            }),
            ..Default::default()
        },
    );
    elements.insert(
        "emo1".to_owned(),
        im::RichTextElement {
            tag: im::RichTextElementTag::RichTextTagEmotion as i32,
            emotion_property: Some(im::EmotionProperty {
                key: "sticker_ok".to_owned(),
                description: "OK".to_owned(),
            }),
            ..Default::default()
        },
    );

    let rt = im::RichText {
        element_ids: vec!["p1".to_owned()],
        inner_text: "fallback".to_owned(),
        elements,
        image_ids: vec!["img3_orphan".to_owned()],
        media_ids: vec!["vid1".to_owned()],
        ..Default::default()
    };

    let decoded = decode_rich_text_with_self(&rt, "u_me");
    assert_eq!(decoded.mentions.len(), 1);
    assert_eq!(decoded.mentions[0].user_id, "u_me");
    assert_eq!(decoded.mentions[0].name, "李四");
    assert!(decoded.mentions[0].is_me);

    // Must preserve ALL 6 media attachments (3 images + 1 video + 1 file + 1 sticker)!
    assert_eq!(decoded.attachments.len(), 6);
    assert_eq!(decoded.attachments[0].kind, AttachmentKind::Image);
    assert_eq!(decoded.attachments[0].media_key, "img_v3_first");
    assert_eq!(decoded.attachments[1].media_key, "img_v3_second");
    assert_eq!(decoded.attachments[2].media_key, "img_v3_third");
    assert_eq!(decoded.attachments[3].kind, AttachmentKind::Media);
    assert_eq!(decoded.attachments[3].media_key, "media_key_1");

    let kinds: Vec<AttachmentKind> = decoded.attachments.iter().map(|a| a.kind).collect();
    assert!(kinds.contains(&AttachmentKind::File));
    assert!(kinds.contains(&AttachmentKind::Sticker));
    assert!(decoded.text.contains("@李四"));
    assert!(decoded.text.contains("[图片 #1]"));
    assert!(decoded.text.contains("[图片 #2]"));
    assert!(decoded.text.contains("[图片 #3]"));
    assert!(decoded.text.contains("[视频 #4]"));

    // Verify 1-arg public signature `decode_rich_text`.
    let decoded_plain = decode_rich_text(&rt);
    assert_eq!(decoded_plain.attachments.len(), 6);
    assert!(!decoded_plain.mentions[0].is_me);
}

#[test]
fn decode_all_message_content_types() {
    // Image v1
    let img_v1 = im::ImageContent {
        image: Some(im::ImageSet {
            key: "img_v1_k".to_owned(),
            origin: Some(im::ImageMeta {
                key: "img_v1_origin".to_owned(),
                width: 1024,
                height: 768,
                mime: "image/png".to_owned(),
                size: 2048,
                ..Default::default()
            }),
            ..Default::default()
        }),
    };
    let c_img1 = decode_message_content(5, &img_v1.encode_to_vec()).unwrap();
    assert_eq!(c_img1.attachments.len(), 1);
    assert_eq!(c_img1.attachments[0].media_key, "img_v1_origin");
    assert!(!c_img1.attachments[0].encrypted);

    // Image encrypted JSON/v2
    let c_img_enc = decode_message_content(
        5,
        br#"{"image_key":"enc_img_v2_abc","width":500,"height":400,"encrypted":true}"#,
    )
    .unwrap();
    assert_eq!(c_img_enc.attachments.len(), 1);
    assert!(c_img_enc.attachments[0].encrypted);
    assert!(c_img_enc.text.contains("加密图片"));

    // File
    let file_pb = im::FileContent {
        key: "file_123".to_owned(),
        name: "report.pdf".to_owned(),
        size: 8192,
        mime: "application/pdf".to_owned(),
        source: 1,
        encrypted: false,
    };
    let c_file = decode_message_content(3, &file_pb.encode_to_vec()).unwrap();
    assert_eq!(c_file.attachments[0].kind, AttachmentKind::File);
    assert_eq!(c_file.attachments[0].filename.as_deref(), Some("report.pdf"));

    // Media
    let media_pb = im::MediaContent {
        key: "vid_123".to_owned(),
        name: "clip.mp4".to_owned(),
        size: 65536,
        mime: "video/mp4".to_owned(),
        duration_ms: 12000,
        ..Default::default()
    };
    let c_media = decode_message_content(15, &media_pb.encode_to_vec()).unwrap();
    assert_eq!(c_media.attachments[0].kind, AttachmentKind::Media);

    // Audio
    let audio_pb = im::AudioContent {
        key: "aud_1".to_owned(),
        duration_ms: 3400,
        recognized_text: "明天开会".to_owned(),
        mime: "audio/opus".to_owned(),
        size: 1200,
    };
    let c_audio = decode_message_content(7, &audio_pb.encode_to_vec()).unwrap();
    assert_eq!(c_audio.attachments[0].kind, AttachmentKind::Audio);
    assert!(c_audio.text.contains("明天开会"));

    // Sticker
    let sticker_pb = im::StickerContent {
        key: "stk_1".to_owned(),
        sticker_id: "sid_1".to_owned(),
        width: 240,
        height: 240,
        description: "加油".to_owned(),
        ..Default::default()
    };
    let c_sticker = decode_message_content(10, &sticker_pb.encode_to_vec()).unwrap();
    assert_eq!(c_sticker.attachments[0].kind, AttachmentKind::Sticker);

    // Card with embedded image
    let card_pb = im::CardContent {
        header_title: "发布告警".to_owned(),
        json_payload: serde_json::json!({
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

    // Recursive MergeForward (2 levels deep)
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
        im::Chatter {
            id: "u1".to_owned(),
            name: "张三".to_owned(),
            chatter_type: im::ChatterType::User as i32,
            ..Default::default()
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

    // Location(20), System(6), ShareUserCard(23), ShareGroupChat(9), Calendar(12/16), VideoChat(19), Email(8), Hongbao(17)
    let c_loc = decode_message_content(
        20,
        r#"{"name":"字节跳动广场","address":"北京市海淀区","latitude":39.98,"longitude":116.32}"#
            .as_bytes(),
    )
    .unwrap();
    assert!(c_loc.text.contains("[位置]"));
    assert!(c_loc.text.contains("字节跳动广场"));

    let c_sys = decode_message_content(
        6,
        r#"{"template":"{user} 加入了群聊","values":{"user":"王五"}}"#.as_bytes(),
    )
    .unwrap();
    assert_eq!(c_sys.text, "王五 加入了群聊");

    let c_user_card =
        decode_message_content(23, r#"{"user_id":"u99","name":"赵六"}"#.as_bytes()).unwrap();
    assert!(c_user_card.text.contains("赵六"));

    let c_group_card =
        decode_message_content(9, r#"{"chat_id":"c88","chat_name":"架构讨论群"}"#.as_bytes())
            .unwrap();
    assert!(c_group_card.text.contains("架构讨论群"));

    let c_cal12 =
        decode_message_content(12, r#"{"summary":"周例会","location":"3F-A1"}"#.as_bytes())
            .unwrap();
    assert!(c_cal12.text.contains("周例会"));
    let c_cal16 =
        decode_message_content(16, r#"{"summary":"架构评审"}"#.as_bytes()).unwrap();
    assert!(c_cal16.text.contains("架构评审"));

    let c_vc = decode_message_content(
        19,
        r#"{"topic":"线上复盘","meeting_no":"123 456 789"}"#.as_bytes(),
    )
    .unwrap();
    assert!(c_vc.text.contains("[视频会议]"));
    assert!(c_vc.text.contains("线上复盘"));

    let c_email = decode_message_content(
        8,
        r#"{"subject":"季度报告","snippet":"请查收附件"}"#.as_bytes(),
    )
    .unwrap();
    assert!(c_email.text.contains("季度报告"));

    let c_hongbao = decode_message_content(17, r#"{"subject":"恭喜发财"}"#.as_bytes()).unwrap();
    assert!(c_hongbao.text.contains("[红包]"));
    assert!(c_hongbao.text.contains("恭喜发财"));

    // Protobuf-wire Image v2 with crypto bytes (encrypted)
    #[derive(Clone, PartialEq, prost::Message)]
    struct TestImgSetV2 {
        #[prost(string, tag = "1")]
        key: String,
        #[prost(bytes = "vec", tag = "5")]
        crypto: Vec<u8>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct TestImgContentV2 {
        #[prost(message, optional, tag = "2")]
        image_v2: Option<TestImgSetV2>,
    }
    let pb_img_v2 = TestImgContentV2 {
        image_v2: Some(TestImgSetV2 {
            key: "img_v2_secret_key".to_owned(),
            crypto: vec![1, 2, 3, 4],
        }),
    };
    let c_img2 = decode_message_content(5, &pb_img_v2.encode_to_vec()).unwrap();
    assert_eq!(c_img2.attachments.len(), 1);
    assert_eq!(c_img2.attachments[0].media_key, "img_v2_secret_key");
    assert!(c_img2.attachments[0].encrypted);
}

#[test]
fn normalize_message_and_encode_send_message_roundtrip() {
    let mentions = vec![SendMention {
        user_id: "u_target".to_owned(),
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
    )
    .unwrap();

    assert_eq!(req.message_type, im::MessageType::Post as i32);
    assert_eq!(req.chat_id, "chat-100");
    assert_eq!(req.cid, "cid-001");
    assert_eq!(req.root_id, "root-1");
    assert_eq!(req.parent_id, "parent-1");
    assert_eq!(req.thread_id, "root-1");

    // Feed encoded bytes back into normalize_message to verify complete roundtrip!
    let raw_msg = im::Message {
        id: "msg-500".to_owned(),
        message_type: req.message_type,
        from_id: "u_sender".to_owned(),
        create_time: 1_700_000_000_123,
        content: req.content,
        chat_id: req.chat_id,
        position: 42,
        root_id: req.root_id,
        parent_id: req.parent_id,
        cid: req.cid,
        ..Default::default()
    };

    let normalized = normalize_message(&raw_msg, false, true, "u_target");
    assert_eq!(normalized.msg_type, MessageType::Post);
    assert_eq!(normalized.position, Some(42));
    assert_eq!(normalized.chat.chat_type, ChatType::TopicGroup);
    assert!(normalized.chat.is_thread_chat);
    assert_eq!(normalized.thread.scope, ThreadScope::Topic);
    assert_eq!(normalized.thread.reply_anchor.as_deref(), Some("root-1"));
    assert!(normalized.flags.at_me);
    assert_eq!(normalized.content.title.as_deref(), Some("排查结论"));
    assert_eq!(normalized.content.mentions.len(), 1);
    assert_eq!(normalized.content.mentions[0].user_id, "u_target");
    assert!(normalized.content.mentions[0].is_me);
    assert!(normalized.content.text.contains("@张三"));
    assert!(normalized.content.text.contains("https://example.com"));
    assert!(normalized.content.text.contains("let x = 1;"));

    // Verify Image and File encoding as well.
    let img_req = encode_send_message_request(
        "chat-100",
        &SendContent::Image {
            media_key: "img_v3_xyz".to_owned(),
        },
        "cid-002",
        None,
        None,
        false,
    )
    .unwrap();
    assert_eq!(img_req.message_type, im::MessageType::Image as i32);
    let img_decoded = decode_message_content(5, &img_req.content).unwrap();
    assert_eq!(img_decoded.attachments[0].media_key, "img_v3_xyz");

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
    )
    .unwrap();
    assert_eq!(file_req.message_type, im::MessageType::File as i32);
    let file_decoded = decode_message_content(3, &file_req.content).unwrap();
    assert_eq!(file_decoded.attachments[0].media_key, "file_v3_abc");
    assert_eq!(
        file_decoded.attachments[0].filename.as_deref(),
        Some("bundle.tar.gz")
    );
    assert_eq!(file_decoded.attachments[0].size, Some(4096));
}
