import { useQueryClient } from "@tanstack/react-query";
import { useEffect } from "react";
import { useAppStore } from "@/store/useAppStore";
import type { EventEnvelope } from "@/types/api";

/**
 * 维护全局单一 SSE 连接（/api/v1/events/stream），跨视图持续收集实时事件并联动刷新账号状态。
 */
export function useEventStream(enabled: boolean) {
  const queryClient = useQueryClient();
  const setSseState = useAppStore((s) => s.setSseState);
  const pushLiveEvent = useAppStore((s) => s.pushLiveEvent);
  const recordHeartbeat = useAppStore((s) => s.recordHeartbeat);

  useEffect(() => {
    if (!enabled) {
      setSseState("disconnected");
      return;
    }

    setSseState("connecting");
    const source = new EventSource("/api/v1/events/stream?from_now=true", {
      withCredentials: true,
    });

    const handleEnvelope = (raw: string) => {
      try {
        const envelope = JSON.parse(raw) as EventEnvelope;
        if (envelope.event_type === "heartbeat") {
          recordHeartbeat(envelope.data.latest_seq_id, envelope.data.server_time);
          return;
        }
        pushLiveEvent(envelope);
        if (envelope.event_type === "account.status_changed") {
          void queryClient.invalidateQueries({ queryKey: ["status"] });
          void queryClient.invalidateQueries({ queryKey: ["accounts"] });
        }
      } catch {
        // 忽略无法解析的异常帧
      }
    };

    source.onopen = () => {
      setSseState("connected");
    };

    source.onerror = () => {
      if (source.readyState === EventSource.CLOSED) {
        setSseState("error");
      } else {
        setSseState("connecting");
      }
    };

    const eventNames = [
      "message.received",
      "message.recalled",
      "account.status_changed",
      "heartbeat",
    ] as const;

    const listeners = eventNames.map((name) => {
      const fn = (ev: MessageEvent<string>) => handleEnvelope(ev.data);
      source.addEventListener(name, fn);
      return { name, fn };
    });

    return () => {
      for (const { name, fn } of listeners) {
        source.removeEventListener(name, fn);
      }
      source.close();
      setSseState("disconnected");
    };
  }, [enabled, pushLiveEvent, queryClient, recordHeartbeat, setSseState]);
}
