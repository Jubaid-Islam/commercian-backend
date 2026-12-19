import type { Server as HTTPServer } from 'node:http';
import { Server, type Socket } from 'socket.io';
import Conversation from './models/Conversation.js';
import Report from './models/Report.js';

type PeerRoom = {
  partnerId: string;
  ownSessionId: string;
  partnerSessionId: string;
  roomId: string;
  conversationId: string;
};

const RECONNECT_GRACE_MS = 12_000;

export function createSocketServer(httpServer: HTTPServer) {
  const io = new Server(httpServer, {
    cors: {
      origin: process.env.CLIENT_URL || 'http://localhost:3000',
      methods: ['GET', 'POST'],
    },
  });

  const waiting = new Set<string>();
  const rooms = new Map<string, PeerRoom>();
  const sessions = new Map<string, string>();
  const blocked = new Set<string>();
  const disconnectTimers = new Map<string, NodeJS.Timeout>();

  const pairKey = (first: string, second: string) =>
    [first, second].sort().join(':');

  const endRoom = async (socket: Socket, notify = true) => {
    const pair = rooms.get(socket.id);
    if (!pair) return;

    await Conversation.findByIdAndDelete(pair.conversationId).catch(() => undefined);
    rooms.delete(socket.id);
    rooms.delete(pair.partnerId);

    const partner = io.sockets.sockets.get(pair.partnerId);
    partner?.leave(pair.roomId);
    socket.leave(pair.roomId);

    if (notify) {
      partner?.emit('chat-ended');
      socket.emit('chat-ended');
    }
  };

  const setRoom = (
    first: Socket,
    second: Socket,
    conversationId: string,
    firstSessionId: string,
    secondSessionId: string
  ) => {
    const roomId = `${conversationId}`;
    first.join(roomId);
    second.join(roomId);

    const firstPair: PeerRoom = {
      partnerId: second.id,
      ownSessionId: firstSessionId,
      partnerSessionId: secondSessionId,
      roomId,
      conversationId,
    };
    const secondPair: PeerRoom = {
      partnerId: first.id,
      ownSessionId: secondSessionId,
      partnerSessionId: firstSessionId,
      roomId,
      conversationId,
    };

    rooms.set(first.id, firstPair);
    rooms.set(second.id, secondPair);
  };

  const findPartner = async (socket: Socket) => {
    waiting.delete(socket.id);
    const ownSessionId = socket.handshake.auth.sessionId as string | undefined;
    if (!ownSessionId) return;

    const candidateId = [...waiting].find((socketId) => {
      if (socketId === socket.id) return false;
      const candidate = io.sockets.sockets.get(socketId);
      const candidateSessionId = candidate?.handshake.auth.sessionId as string | undefined;
      return candidateSessionId
        ? !blocked.has(pairKey(ownSessionId, candidateSessionId))
        : false;
    });

    if (!candidateId) {
      waiting.add(socket.id);
      socket.emit('searching');
      return;
    }

    waiting.delete(candidateId);
    const partner = io.sockets.sockets.get(candidateId);
    if (!partner) {
      waiting.add(socket.id);
      socket.emit('searching');
      return;
    }

    const partnerSessionId = partner.handshake.auth.sessionId as string | undefined;
    if (!partnerSessionId) {
      waiting.add(socket.id);
      socket.emit('searching');
      return;
    }

    const conversation = await Conversation.create({
      participants: [ownSessionId, partnerSessionId],
      active: true,
      messages: [],
    });

    setRoom(socket, partner, conversation.id, ownSessionId, partnerSessionId);
    socket.emit('matched', { roomId: conversation.id, history: [] });
    partner.emit('matched', { roomId: conversation.id, history: [] });
  };

  io.on('connection', (socket) => {
    const sessionId = socket.handshake.auth.sessionId as string | undefined;
    if (sessionId) {
      sessions.set(sessionId, socket.id);
      const timer = disconnectTimers.get(sessionId);
      if (timer) {
        clearTimeout(timer);
        disconnectTimers.delete(sessionId);
      }
    }

    io.emit('online-count', io.engine.clientsCount);

    socket.on('resume-session', async () => {
      if (!sessionId) return;
      const conversation = await Conversation.findOne({
        active: true,
        participants: sessionId,
      }).sort({ updatedAt: -1 });

      if (!conversation) {
        socket.emit('no-active-chat');
        return;
      }

      const partnerSessionId = conversation.participants.find(
        (participant: string) => participant !== sessionId
      ) as string | undefined;
      if (!partnerSessionId) {
        socket.emit('no-active-chat');
        return;
      }

      const partnerSocketId = sessions.get(partnerSessionId);
      const partner = partnerSocketId
        ? io.sockets.sockets.get(partnerSocketId)
        : undefined;

      const history = conversation.messages.map((message: {
        id: string;
        senderSessionId: string;
        text: string;
        sentAt: number;
        read: boolean;
      }) => ({
        id: message.id,
        text: message.text,
        sentAt: message.sentAt,
        own: message.senderSessionId === sessionId,
        read: message.read,
      }));

      if (partner) {
        setRoom(socket, partner, conversation.id, sessionId, partnerSessionId);
        socket.emit('matched', { roomId: conversation.id, history });
        partner.emit('matched', {
          roomId: conversation.id,
          history: history.map((message: {
            id: string;
            text: string;
            sentAt: number;
            own: boolean;
            read: boolean;
          }) => ({ ...message, own: !message.own })),
        });
      } else {
        socket.emit('matched', { roomId: conversation.id, history });
      }
    });

    socket.on('find-partner', () => {
      void findPartner(socket);
    });

    socket.on('next', async () => {
      await endRoom(socket);
      waiting.delete(socket.id);
      await findPartner(socket);
    });

    socket.on('message', async (payload: {
      id: string;
      text: string;
      sentAt: number;
    }) => {
      const pair = rooms.get(socket.id);
      if (!pair || typeof payload.text !== 'string') return;

      const text = payload.text.trim().slice(0, 1000);
      if (!text || !sessionId) return;

      await Conversation.findByIdAndUpdate(pair.conversationId, {
        $push: {
          messages: {
            id: payload.id,
            senderSessionId: sessionId,
            text,
            sentAt: payload.sentAt || Date.now(),
            read: false,
          },
        },
      });

      io.to(pair.partnerId).emit('message', {
        id: payload.id,
        text,
        sentAt: payload.sentAt || Date.now(),
        own: false,
      });
    });

    socket.on('message-read', async (messageId: string) => {
      const pair = rooms.get(socket.id);
      if (!pair) return;

      await Conversation.findOneAndUpdate(
        { _id: pair.conversationId, 'messages.id': messageId },
        { $set: { 'messages.$.read': true } }
      ).catch(() => undefined);

      io.to(pair.partnerId).emit('message-read', messageId);
    });

    socket.on('typing', (isTyping: boolean) => {
      const pair = rooms.get(socket.id);
      if (pair) io.to(pair.partnerId).emit('typing', Boolean(isTyping));
    });

    socket.on('report', async (reason: string) => {
      const pair = rooms.get(socket.id);
      if (!pair) return;

      blocked.add(pairKey(pair.ownSessionId, pair.partnerSessionId));
      await Report.create({
        reason: String(reason).slice(0, 200),
      }).catch(() => undefined);
      await endRoom(socket);
    });

    socket.on('leave', () => {
      void endRoom(socket);
      waiting.delete(socket.id);
    });

    socket.on('disconnect', () => {
      waiting.delete(socket.id);
      rooms.delete(socket.id);
      io.emit('online-count', io.engine.clientsCount);

      if (!sessionId) return;
      const timer = setTimeout(async () => {
        const conversation = await Conversation.findOne({
          active: true,
          participants: sessionId,
        }).sort({ updatedAt: -1 });

        if (!conversation) return;
        const partnerSessionId = conversation.participants.find(
          (participant: string) => participant !== sessionId
        ) as string | undefined;
        const partnerSocketId = partnerSessionId
          ? sessions.get(partnerSessionId)
          : undefined;
        const partner = partnerSocketId
          ? io.sockets.sockets.get(partnerSocketId)
          : undefined;

        await Conversation.findByIdAndDelete(conversation.id).catch(() => undefined);
        partner?.emit('chat-ended');
        disconnectTimers.delete(sessionId);
      }, RECONNECT_GRACE_MS);

      disconnectTimers.set(sessionId, timer);
    });
  });

  return io;
}
