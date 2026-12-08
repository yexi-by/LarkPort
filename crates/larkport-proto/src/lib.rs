//! Clean-room static protobuf definitions compiled via `protox` + `prost-build`,
//! plus dynamic `prost-reflect` codec entrypoints.

pub mod frontier {
    include!(concat!(env!("OUT_DIR"), "/larkport.proto.frontier.rs"));
}

pub mod im {
    include!(concat!(env!("OUT_DIR"), "/larkport.proto.im.rs"));
}

#[cfg(test)]
mod tests {
    use prost::Message as _;

    use super::{frontier, im};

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
        let frame = frontier::Frame {
            seqid: 7,
            logid: 99,
            service: 1,
            method: 1,
            headers: vec![frontier::ExtendedEntry {
                key: "type".to_owned(),
                value: "pb".to_owned(),
            }],
            payload_encoding: "gzip".to_owned(),
            payload_type: "pb".to_owned(),
            payload: pkt.encode_to_vec(),
        };

        let decoded_frame = frontier::Frame::decode(frame.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded_frame, frame);
        let decoded_pkt = frontier::Packet::decode(decoded_frame.payload.as_slice()).unwrap();
        assert_eq!(decoded_pkt, pkt);

        let pull_resp = im::PullPacketsBySidsResponse {
            packets: vec![decoded_pkt],
        };
        let decoded_pull =
            im::PullPacketsBySidsResponse::decode(pull_resp.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded_pull.packets.len(), 1);
    }
}
