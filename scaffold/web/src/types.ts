export type OutboundStatus = 'queued' | 'sent' | 'delivered' | 'failed';
export type ConversationStatus = 'open' | 'closed';

export interface WorkspaceMembership {
  id: string;
  role: string;
}

export interface UserProfile {
  sub: string;
  name?: string;
  email?: string;
  workspaces: WorkspaceMembership[];
}

export interface Conversation {
  workspace: string;
  contact: string;
  assignee: string | null;
  status: ConversationStatus;
  lastMessage?: string;
  createdAt?: string;
  updatedAt: string;
}

export interface MessageItem {
  direction: 'inbound' | 'outbound';
  id: string;
  client_ref?: string;
  message_id?: string | null;
  status?: OutboundStatus;
  text: string;
  timestamp: string;
}

export type WsFrame =
  | {
      seq: number;
      type: 'message.inbound';
      workspace?: string;
      contact: string;
      message_id: string;
      text?: string;
      occurred_at?: string;
    }
  | {
      seq: number;
      type: 'message.status';
      workspace?: string;
      contact: string;
      client_ref: string;
      status: OutboundStatus;
      message_id?: string;
      text?: string;
      timestamp?: string;
    }
  | {
      seq: number;
      type: 'conversation.assigned';
      workspace?: string;
      contact: string;
      assignee: string | null;
    }
  | {
      seq: number;
      type: 'conversation.status';
      workspace?: string;
      contact: string;
      status: ConversationStatus;
    };

export const STATUS_RANK: Record<OutboundStatus, number> = {
  queued: 1,
  sent: 2,
  delivered: 3,
  failed: 3,
};
