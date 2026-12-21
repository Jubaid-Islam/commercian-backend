import type { Server as HTTPServer } from 'node:http';
import { Server, type Socket } from 'socket.io';
import { isCategory, type Category } from './categories.js';
import Conversation from './models/Conversation.js';
import Person from './models/Person.js';
import Report from './models/Report.js';

type PeerRoom = {
  partnerId: string;
  ownSessionId: string;
  partnerSessionId: string;
  roomId: string;
  conversationId: string;
  ownCategory: Category | undefined;
  partnerCategory: Category | undefined;
};

const RECONNECT_GRACE_MS = 12_000;
const BAN_DURATION_MS = 4 * 24 * 60 * 60 * 1000;

type ParticipantCategory = {
  sessionId: string;
  category: Category;
};

function normalizeIpAddress(address: string) {
  return address.replace(/^::ffff:/, '');
}

function getClientIp(socket: Socket) {
  const forwardedFor = socket.handshake.headers['x-forwarded-for'];
  const forwardedIp = Array.isArray(forwardedFor)
    ? forwardedFor[0]
    : forwardedFor?.split(',')[0];
  return normalizeIpAddress(forwardedIp?.trim() || socket.handshake.address);
}

async function getActiveBan(ipAddress: string) {
  const bans = await Report.find({
    ipAddress,
    ban: { $in: ['ban', 'permanent'] },
  }).sort({ createdAt: -1 });

  for (const ban of bans) {
    if (ban.ban === 'permanent') return ban;

    let expiresAt = ban.expiresAt as Date | undefined;
    if (!expiresAt) {
      expiresAt = new Date(Date.now() + BAN_DURATION_MS);
      await Report.updateOne({ _id: ban._id }, { $set: { expiresAt } });
    }

    if (expiresAt.getTime() > Date.now()) return ban;
  }

  return undefined;
}

export function createSocketServer(httpServer: HTTPServer) {
  const io = new Server(httpServer, {
    cors: {
      origin: process.env.CLIENT_URL || 'http://localhost:3000',
      methods: ['GET', 'POST'],
    },
  });

  const waiting = new Map<string, Category>();
  const rooms = new Map<string, PeerRoom>();
  const sessions = new Map<string, string>();
  const blocked = new Set<string>();
  const lastPartners = new Map<string, string>();
  const disconnectTimers = new Map<string, NodeJS.Timeout>();

  const pairKey = (first: string, second: string) =>
    [first, second].sort().join(':');

  const endRoom = async (
    socket: Socket,
    notify = true,
    notifyOwn = true
  ) => {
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
      if (notifyOwn) socket.emit('chat-ended');
    }
  };

  const setRoom = (
    first: Socket,
    second: Socket,
    conversationId: string,
    firstSessionId: string,
    secondSessionId: string,
    firstCategory: Category | undefined,
    secondCategory: Category | undefined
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
      ownCategory: firstCategory,
      partnerCategory: secondCategory,
    };
    const secondPair: PeerRoom = {
      partnerId: first.id,
      ownSessionId: secondSessionId,
      partnerSessionId: firstSessionId,
      roomId,
      conversationId,
      ownCategory: secondCategory,
      partnerCategory: firstCategory,
    };

    rooms.set(first.id, firstPair);
    rooms.set(second.id, secondPair);
    lastPartners.set(firstSessionId, secondSessionId);
    lastPartners.set(secondSessionId, firstSessionId);
  };

  const findPartner = async (socket: Socket) => {
    waiting.delete(socket.id);
    const ownSessionId = socket.handshake.auth.sessionId as string | undefined;
    const ownCategory = socket.data.category as Category | undefined;
    if (!ownSessionId || !ownCategory) return;

    const candidateId = [...waiting.keys()].find((socketId) => {
      if (socketId === socket.id) return false;
      const candidate = io.sockets.sockets.get(socketId);
      const candidateSessionId = candidate?.handshake.auth.sessionId as string | undefined;
      return candidateSessionId
        ? !blocked.has(pairKey(ownSessionId, candidateSessionId)) &&
          lastPartners.get(ownSessionId) !== candidateSessionId &&
          lastPartners.get(candidateSessionId) !== ownSessionId
        : false;
    });

    if (!candidateId) {
      waiting.set(socket.id, ownCategory);
      socket.emit('searching');
      return;
    }

    const partnerCategory = waiting.get(candidateId);
    waiting.delete(candidateId);
    const partner = io.sockets.sockets.get(candidateId);
    if (!partner) {
      waiting.set(socket.id, ownCategory);
      socket.emit('searching');
      return;
    }

    const partnerSessionId = partner.handshake.auth.sessionId as string | undefined;
    if (!partnerSessionId) {
      waiting.set(socket.id, ownCategory);
      socket.emit('searching');
      return;
    }

    if (!partnerCategory) {
      waiting.set(socket.id, ownCategory);
      socket.emit('searching');
      return;
    }

    const conversation = await Conversation.create({
      participants: [ownSessionId, partnerSessionId],
      participantCategories: [
        { sessionId: ownSessionId, category: ownCategory },
        { sessionId: partnerSessionId, category: partnerCategory },
      ],
      active: true,
      messages: [],
    });

    setRoom(
      socket,
      partner,
      conversation.id,
      ownSessionId,
      partnerSessionId,
      ownCategory,
      partnerCategory
    );
    socket.emit('matched', {
      roomId: conversation.id,
      history: [],
      categories: { own: ownCategory, partner: partnerCategory },
    });
    partner.emit('matched', {
      roomId: conversation.id,
      history: [],
      categories: { own: partnerCategory, partner: ownCategory },
    });
  };

  io.on('connection', (socket) => {
    const sessionId = socket.handshake.auth.sessionId as string | undefined;
    if (!sessionId) {
      socket.emit('session-id-required');
      socket.disconnect(true);
      return;
    }

    const ipAddress = getClientIp(socket);

    // Run DB/ban setup inside a promise so socket listeners are attached
    // synchronously and events emitted immediately on connect (like
    // 'resume-session') are never dropped while awaiting MongoDB.
    const ready: Promise<boolean> = (async () => {
      try {
        await Person.findOneAndUpdate(
          { ipAddress },
          {
            $set: { ipAddress },
            $addToSet: { sessionIds: sessionId },
          },
          { upsert: true, new: true, runValidators: true }
        );
      } catch (error) {
        console.error('Failed to save person:', error);
        socket.emit('server-error');
        socket.disconnect(true);
        return false;
      }

      let activeBan;
      try {
        activeBan = await getActiveBan(ipAddress);
      } catch (error) {
        console.error('Failed to check ban status:', error);
        socket.emit('server-error');
        socket.disconnect(true);
        return false;
      }

      if (activeBan) {
        const permanent = activeBan.ban === 'permanent';
        socket.emit('banned', {
          permanent,
          expiresAt: permanent ? undefined : activeBan.expiresAt,
        });
        socket.disconnect(true);
        return false;
      }

      if (!socket.connected) return false;

      const authCategory = socket.handshake.auth.category;
      socket.data.category = isCategory(authCategory) ? authCategory : undefined;
      sessions.set(sessionId, socket.id);
      const timer = disconnectTimers.get(sessionId);
      if (timer) {
        clearTimeout(timer);
        disconnectTimers.delete(sessionId);
      }

      io.emit('online-count', io.engine.clientsCount);
      return true;
    })();

    socket.on('resume-session', async () => {
      if (!(await ready) || !socket.connected) return;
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
      const participantCategories =
        conversation.participantCategories as ParticipantCategory[];
      const ownCategory = participantCategories.find(
        (participant) => participant.sessionId === sessionId
      )?.category;
      const partnerCategory = participantCategories.find(
        (participant) => participant.sessionId === partnerSessionId
      )?.category;
      const ownCategories =
        ownCategory && partnerCategory
          ? { own: ownCategory, partner: partnerCategory }
          : undefined;
      const partnerCategories =
        ownCategory && partnerCategory
          ? { own: partnerCategory, partner: ownCategory }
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
        setRoom(
          socket,
          partner,
          conversation.id,
          sessionId,
          partnerSessionId,
          ownCategory,
          partnerCategory
        );
        socket.emit('matched', {
          roomId: conversation.id,
          history,
          categories: ownCategories,
        });
        partner.emit('matched', {
          roomId: conversation.id,
          history: history.map((message: {
            id: string;
            text: string;
            sentAt: number;
            own: boolean;
            read: boolean;
          }) => ({ ...message, own: !message.own })),
          categories: partnerCategories,
        });
      } else {
        socket.emit('matched', {
          roomId: conversation.id,
          history,
          categories: ownCategories,
        });
      }
    });

    socket.on('find-partner', async (payload: { category?: unknown }) => {
      if (!(await ready) || !socket.connected) return;
      if (!isCategory(payload?.category)) {
        socket.emit('invalid-category');
        return;
      }
      socket.data.category = payload.category;
      await findPartner(socket);
    });

    socket.on('next', async () => {
      if (!(await ready) || !socket.connected) return;
      await endRoom(socket, true, false);
      waiting.delete(socket.id);
      await findPartner(socket);
    });

    socket.on('message', async (payload: {
      id: string;
      text: string;
      sentAt: number;
    }) => {
      if (!(await ready) || !socket.connected) return;
      const pair = rooms.get(socket.id);
      if (!pair || typeof payload.text !== 'string') return;

      const text = payload.text.trim().slice(0, 1000);
      if (!text) return;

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
      if (!(await ready) || !socket.connected) return;
      const pair = rooms.get(socket.id);
      if (!pair) return;

      await Conversation.findOneAndUpdate(
        { _id: pair.conversationId, 'messages.id': messageId },
        { $set: { 'messages.$.read': true } }
      ).catch(() => undefined);

      io.to(pair.partnerId).emit('message-read', messageId);
    });

    socket.on('typing', async (isTyping: boolean) => {
      if (!(await ready) || !socket.connected) return;
      const pair = rooms.get(socket.id);
      if (pair) io.to(pair.partnerId).emit('typing', Boolean(isTyping));
    });

    socket.on('report', async (reason: string) => {
      if (!(await ready) || !socket.connected) return;
      const pair = rooms.get(socket.id);
      if (!pair) return;

      blocked.add(pairKey(pair.ownSessionId, pair.partnerSessionId));
      let reportedPerson;
      try {
        reportedPerson = await Person.findOne({
          sessionIds: pair.partnerSessionId,
        });
      } catch (error) {
        console.error('Failed to load reported person:', error);
        socket.emit('server-error');
        return;
      }

      if (!reportedPerson) {
        socket.emit('server-error');
        return;
      }

      try {
        await Report.create({
          reason: String(reason).slice(0, 200),
          reporterSessionId: pair.ownSessionId,
          reportedSessionId: pair.partnerSessionId,
          ipAddress: reportedPerson.ipAddress,
        });
      } catch (error) {
        console.error('Failed to save report:', error);
        socket.emit('server-error');
        return;
      }
      await endRoom(socket);
    });

    socket.on('leave', async () => {
      if (!(await ready)) return;
      await endRoom(socket);
      waiting.delete(socket.id);
    });

    socket.on('disconnect', () => {
      waiting.delete(socket.id);
      rooms.delete(socket.id);
      io.emit('online-count', io.engine.clientsCount);

      if (sessions.get(sessionId) !== socket.id) return;

      sessions.delete(sessionId);
      const existingTimer = disconnectTimers.get(sessionId);
      if (existingTimer) clearTimeout(existingTimer);

      const timer = setTimeout(async () => {
        if (disconnectTimers.get(sessionId) !== timer) return;
        disconnectTimers.delete(sessionId);
        if (sessions.has(sessionId)) return;

        const conversation = await Conversation.findOne({
          active: true,
          participants: sessionId,
        }).sort({ updatedAt: -1 });

        if (!conversation) return;
        if (sessions.has(sessionId)) return;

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
      }, RECONNECT_GRACE_MS);

      disconnectTimers.set(sessionId, timer);
    });
  });

  return io;
}
