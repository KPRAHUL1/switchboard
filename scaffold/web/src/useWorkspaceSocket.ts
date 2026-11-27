import { useEffect, useRef, useState } from 'react';
import type { WsFrame } from './types';

export type SocketStatus = 'disconnected' | 'connecting' | 'connected' | 'reconnecting';

export function useWorkspaceSocket(params: {
  workspace: string | null;
  initialSeq: number | null;
  onFrame: (frame: WsFrame) => void;
  onUnauthorized?: () => void;
}): { status: SocketStatus; lastSeq: number } {
  const { workspace, initialSeq, onFrame, onUnauthorized } = params;
  const [status, setStatus] = useState<SocketStatus>('disconnected');
  const [lastSeq, setLastSeq] = useState<number>(0);

  const lastSeqRef = useRef<number>(0);
  const onFrameRef = useRef(onFrame);
  const onUnauthRef = useRef(onUnauthorized);
  onFrameRef.current = onFrame;
  onUnauthRef.current = onUnauthorized;

  useEffect(() => {
    if (!workspace || initialSeq === null) {
      setStatus('disconnected');
      return;
    }

    lastSeqRef.current = initialSeq;
    setLastSeq(initialSeq);

    let disposed = false;
    let ws: WebSocket | null = null;
    let reconnectTimer: number | undefined;
    let attempt = 0;

    const connect = () => {
      if (disposed) return;
      setStatus(attempt === 0 ? 'connecting' : 'reconnecting');

      const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      const url = `${proto}//${window.location.host}/ws?workspace=${encodeURIComponent(workspace)}&after=${lastSeqRef.current}`;

      ws = new WebSocket(url);
      let opened = false;

      ws.addEventListener('open', () => {
        if (disposed) {
          ws?.close();
          return;
        }
        opened = true;
        attempt = 0;
        setStatus('connected');
      });

      ws.addEventListener('message', (event) => {
        if (disposed || typeof event.data !== 'string') return;
        try {
          const frame = JSON.parse(event.data) as WsFrame;
          if (!frame || typeof frame.seq !== 'number') return;
          if (frame.seq <= lastSeqRef.current) return;
          lastSeqRef.current = frame.seq;
          setLastSeq(frame.seq);
          onFrameRef.current(frame);
        } catch {
          // ignore malformed frames
        }
      });

      ws.addEventListener('close', (ev) => {
        if (disposed) return;
        if (!opened && ev.code === 1006 && attempt >= 2) {
          onUnauthRef.current?.();
        }
        const delayMs = Math.min(5000, 500 * Math.pow(2, attempt));
        attempt++;
        setStatus('reconnecting');
        reconnectTimer = window.setTimeout(connect, delayMs);
      });
    };

    connect();

    return () => {
      disposed = true;
      if (reconnectTimer !== undefined) window.clearTimeout(reconnectTimer);
      if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) {
        ws.close();
      }
    };
  }, [workspace, initialSeq]);

  return { status, lastSeq };
}
